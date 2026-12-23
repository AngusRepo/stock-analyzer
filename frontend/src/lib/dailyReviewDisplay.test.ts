import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { buildSimRow, postOutcome } from './simroomModel'
import { formatReviewWeightPct, resolveDailyReviewDisplay, resolvePipelineSymbolDailyReview } from './dailyReviewDisplay'
import { ENTRY_REASON_CODES, formatDailyReviewReason, formatDailyReviewReasons, humanEntryReason } from './orderReason'
import { EXECUTION_REASON_CODES, formatPendingBuyExecutionBadge } from './pendingBuyExecutionUi'

const NOW = Date.parse('2026-12-23T10:05:00+08:00')
const QUOTE = { price: 112.5, as_of: new Date(NOW - 5_000).toISOString(), reference_price: 112.0 }
const PLAN_ID = 'a'.repeat(64)

function make1223PendingItem(overrides: Record<string, any> = {}, reviewOverrides: Record<string, any> = {}) {
  return {
    symbol: '3045',
    name: '台灣大',
    ml_entry_price: 112,
    execution_status: 'checked_waiting',
    watch_points: [`l4_plan:${PLAN_ID}`],
    planned_allocation: {
      plan_id: PLAN_ID,
      review_checksum: 'b'.repeat(64),
      finalized_at: '2026-12-23T00:40:00Z',
      target_weight: 0.1789,
      target_value: 170_336,
      original_target_weight: 0.1789,
      original_target_value: 170_336,
      review_reasons: [],
      review_revision: 0,
      locked: false,
      ...reviewOverrides,
    },
    execution_preview: {
      entry_owner: 'or15-5m-orl8-20-v1',
      or15: {
        action: 'pass',
        reason: 'swing_or15_vwap_relative_strength',
        or_high: 112,
        or_low: 111,
        vwap: 111.8,
        max_buy_price: 114,
        limit_up: 123,
        previous_close: 112,
        checked_at: '2026-12-23 01:50:33',
        conditions: { plan: true, ma60: true, opening_limit: true, atr_once: true, bars: true, or_touch: true, vwap: true, relative_strength: true },
      },
      allocator: {
        action: 'skip',
        reason: 'l4_target_zeroed_by_daily_review',
        budget_cap: 0,
        target_value: 0,
        available_cash: 300_000,
        l5_status: 'pass',
        l5_reasons: [],
        checked_at: '2026-12-23 01:52:00',
      },
      last_blocker: null,
    },
    ...overrides,
  }
}

test('12/23 two-revision data: revision 0 unchanged; revision 1 shows 17.9% -> 0% and correlation reason on BOTH Trading Room and Pipeline Tracking', () => {
  // Revision 0 (08:40 premarket seal): 3045 = 0.1789, 2880 = 0.1000, no reasons.
  const rev0Item3045 = make1223PendingItem()
  const rev0Row3045 = buildSimRow(rev0Item3045, QUOTE, NOW)
  assert.equal(rev0Row3045.reviewChanged, false)
  assert.equal(rev0Row3045.reviewWeightLabel, null)
  assert.equal(rev0Row3045.reviewReasonText, null)
  assert.equal(rev0Row3045.weight, 0.1789)

  const rev0Pipe3045 = resolvePipelineSymbolDailyReview({
    symbol: '3045',
    planId: PLAN_ID,
    planWeight: 0.1789,
    pendingAllocation: rev0Item3045.planned_allocation,
    dailyReview: { revision: 0, weights: { '3045': 0.1789, '2880': 0.10 }, reasons: { '3045': [], '2880': [] } },
  })
  assert.equal(rev0Pipe3045.changed, false)
  assert.equal(rev0Pipe3045.pipelineTodayLabel, null)
  assert.equal(rev0Pipe3045.reasonText, null)

  // Revision 1 (09:51 daily review): ONLY 3045 changed 0.1789 -> 0 due to position_correlation_cap:2412:0.7033; 2880 untouched.
  const rev1Item3045 = make1223PendingItem(
    {
      execution_preview: {
        ...make1223PendingItem().execution_preview,
        last_blocker: { reason: 'l4_target_zeroed_by_daily_review', detail: null, checked_at: '2026-12-23 01:52:00' },
      },
    },
    {
      target_weight: 0,
      target_value: 0,
      original_target_weight: 0.1789,
      original_target_value: 170_336,
      review_reasons: ['position_correlation_cap:2412:0.7033'],
      review_revision: 1,
    },
  )
  const rev1Row3045 = buildSimRow(rev1Item3045, QUOTE, NOW)
  assert.equal(rev1Row3045.reviewChanged, true)
  assert.equal(rev1Row3045.weight, 0, 'today effective weight stays 0 for totals & cash reservation')
  assert.equal(rev1Row3045.allocValue, 0, 'today effective value stays 0 for totals')
  assert.equal(rev1Row3045.originalWeight, 0.1789)
  assert.equal(rev1Row3045.reviewWeightLabel, '計畫 17.9% → 今日 0%')
  assert.equal(rev1Row3045.reviewReasonText, '和持股 2412 相關性 0.70，超過上限')
  assert.equal(rev1Row3045.status, 'stop')
  assert.equal(postOutcome(rev1Row3045), 'blocked')
  assert.match(rev1Row3045.blockerText ?? '', /和持股 2412 相關性 0\.70，超過上限/)
  assert.ok(!String(rev1Row3045.blockerText ?? '').includes('已達 L4 目標或保留現金'))

  // Pipeline Tracking via pendingAllocation AND via maturity daily_review BOTH agree identically with Trading Room.
  const rev1DailyReview = {
    revision: 1,
    weights: { '3045': 0, '2880': 0.10 },
    reasons: { '3045': ['position_correlation_cap:2412:0.7033'], '2880': [] },
  }
  const pipeViaPending = resolvePipelineSymbolDailyReview({
    symbol: '3045',
    planId: PLAN_ID,
    planWeight: 0.1789,
    pendingAllocation: rev1Item3045.planned_allocation,
    dailyReview: rev1DailyReview,
  })
  const pipeViaMaturityOnly = resolvePipelineSymbolDailyReview({
    symbol: '3045',
    planId: PLAN_ID,
    planWeight: 0.1789,
    pendingAllocation: null,
    dailyReview: rev1DailyReview,
  })
  for (const pipe of [pipeViaPending, pipeViaMaturityOnly]) {
    assert.equal(pipe.changed, true)
    assert.equal(pipe.tradingRoomLabel, '計畫 17.9% → 今日 0%')
    assert.equal(pipe.pipelineTodayLabel, '今日已改為 0%')
    assert.equal(pipe.reasonText, '和持股 2412 相關性 0.70，超過上限')
  }

  // Unchanged symbol (2880): renders identically to before on BOTH Trading Room and Pipeline Tracking.
  const rev1Item2880 = make1223PendingItem(
    { symbol: '2880', name: '華南金' },
    { target_weight: 0.10, target_value: 95_213, original_target_weight: 0.10, original_target_value: 95_213, review_reasons: [], review_revision: 1 },
  )
  const row2880 = buildSimRow(rev1Item2880, QUOTE, NOW)
  assert.equal(row2880.reviewChanged, false)
  assert.equal(row2880.reviewWeightLabel, null)
  assert.equal(row2880.reviewReasonText, null)
  assert.equal(row2880.weight, 0.10)
  const pipe2880 = resolvePipelineSymbolDailyReview({
    symbol: '2880',
    planId: PLAN_ID,
    planWeight: 0.10,
    pendingAllocation: rev1Item2880.planned_allocation,
    dailyReview: rev1DailyReview,
  })
  assert.equal(pipe2880.changed, false)
  assert.equal(pipe2880.pipelineTodayLabel, null)
  assert.equal(pipe2880.reasonText, null)

  // Totals and cash reservation use today's effective weights (0 + 0.10 = 0.10 -> cash 90%).
  const rows = [rev1Row3045, row2880]
  const weightSum = rows.reduce((acc, r) => acc + (r.weight ?? 0), 0)
  const planValue = rows.reduce((acc, r) => acc + (r.allocValue ?? 0), 0)
  assert.equal(Number(weightSum.toFixed(4)), 0.10)
  assert.equal(planValue, 95_213)
})

test('daily review reason formatting handles correlation, sector cap, backfill, and legacy execution_hard_risk_veto', () => {
  assert.equal(formatReviewWeightPct(0), '0%')
  assert.equal(formatReviewWeightPct(0.1789), '17.9%')
  assert.equal(formatDailyReviewReason('position_correlation_cap:2412:0.7033'), '和持股 2412 相關性 0.70，超過上限')
  assert.equal(formatDailyReviewReason('position_correlation_cap:2412'), '和持股 2412 相關性超過上限')
  assert.equal(formatDailyReviewReason('position_sector_cap:半導體:2/2'), '同產業（半導體）持股已達上限（2/2）')
  assert.equal(formatDailyReviewReason('position_sector_cap:半導體'), '同產業（半導體）持股已達上限')
  assert.equal(formatDailyReviewReason('execution_hard_risk_veto'), '當日進場風控否決')
  assert.equal(formatDailyReviewReasons(['execution_hard_risk_veto']), '當日進場風控否決')
  assert.equal(formatDailyReviewReason('unknown_internal_code_xyz'), '當日覆核調整')

  const legacyDisplay = resolveDailyReviewDisplay({
    originalWeight: 0.1789,
    todayWeight: 0,
    reasons: ['execution_hard_risk_veto'],
  })
  assert.equal(legacyDisplay.changed, true)
  assert.equal(legacyDisplay.tradingRoomLabel, '計畫 17.9% → 今日 0%')
  assert.equal(legacyDisplay.reasonText, '當日進場風控否決')
})

test('contract: every new Card #916 reason code is registered in BOTH orderReason and pendingBuyExecutionUi label maps', () => {
  const requiredCodes = [
    'position_correlation_waiting_exit',
    'l4_target_zeroed_by_daily_review',
    'position_correlation_cap',
    'position_sector_cap',
    'execution_hard_risk_veto',
  ]
  for (const code of requiredCodes) {
    assert.ok(ENTRY_REASON_CODES.includes(code), `ENTRY_REASON_LABEL missing required reason code: ${code}`)
    assert.ok(EXECUTION_REASON_CODES.includes(code), `EXECUTION_REASON_LABELS missing required reason code: ${code}`)
    const entryLabel = humanEntryReason(code, '__MISSING__')
    assert.notEqual(entryLabel, '__MISSING__', `humanEntryReason fell back on ${code}`)
    assert.ok(!entryLabel.includes('_'), `humanEntryReason leaked raw code for ${code}: ${entryLabel}`)
    const badge = formatPendingBuyExecutionBadge({
      execution_status: 'checked_waiting',
      watch_points: [`execution:checked_waiting:${code}`],
    })
    assert.ok(!badge.description.includes(code.replace(/_/g, ' ')), `pendingBuyExecutionUi leaked raw code for ${code}: ${badge.description}`)
  }
})

test('contract: SimRoom and PipelinePage wire daily-review display while keeping totals on today weights', () => {
  const simroom = readFileSync(new URL('../components/simroom/SimRoom.tsx', import.meta.url), 'utf8')
  const pipeline = readFileSync(new URL('../pages/PipelinePage.tsx', import.meta.url), 'utf8')
  assert.ok(simroom.includes('row.reviewChanged && row.reviewWeightLabel'))
  assert.ok(simroom.includes('row.reviewReasonText'))
  assert.ok(simroom.includes('const weightSum = rows.reduce((acc, r) => acc + (r.weight ?? 0), 0)'))
  assert.ok(pipeline.includes('resolvePipelineSymbolDailyReview'))
  assert.ok(pipeline.includes('row.dailyReview.pipelineTodayLabel'))
  assert.ok(pipeline.includes('row.dailyReview.reasonText'))
})
