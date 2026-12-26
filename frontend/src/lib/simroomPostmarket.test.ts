import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { humanEntryReason } from './orderReason'
import { buildCompletedRow, buildSimRow, postOutcome, POST_OUTCOME_LABEL } from './simroomModel'

const CLOSE_MS = Date.parse('2026-12-24T13:45:00+08:00')
const BAR_1320_MS = Date.parse('2026-12-24T13:20:00+08:00')
const BAR_1315_MS = Date.parse('2026-12-24T13:15:00+08:00')
const BAR_1314_MS = Date.parse('2026-12-24T13:14:00+08:00')
const BAR_1025_MS = Date.parse('2026-12-24T10:25:00+08:00')
const INTRADAY_MS = Date.parse('2026-12-24T10:15:00+08:00')

// 12/24 正式結構固定測試資料（僅含代號、原因、價格與比例；不含任何金額、股數、NAV）。
// F1：包含真實 Worker 每輪寫入、時間晚於 daily_assessment 的 execution_blocked last_blocker。
function make1224UnfilledFixture() {
  const baseAtr = {
    policy: 'atr5-sma-second-breakout-s-v2',
    status: 'waiting',
    reason: 'swing_atr_waiting_first_signal',
    signals: [],
  }
  const baseConds = {
    plan: true,
    ma60: true,
    opening_limit: true,
    atr_once: null,
    bars: true,
    or_touch: false,
    vwap: false,
    relative_strength: false,
    window: true,
    quote: true,
    buy_limit: true,
    chase: true,
    position: true,
  }
  return [
    {
      symbol: '3045',
      name: '台灣大',
      execution_status: 'cancelled',
      watch_points: ['execution:cancelled:rod_cancelled'],
      ml_entry_price: 125.5,
      execution_preview: {
        entry_owner: 'or15-5m-orl8-20-v1',
        daily_assessment: {
          action: 'defer',
          reason: 'swing_atr_waiting_first_signal',
          atr_once: baseAtr,
          conditions: baseConds,
          or_high: 126.5,
          or_low: 125.0,
          vwap: 125.72,
          signal_high: 125.5,
          signal_close: 125.5,
          quote_price: 125.5,
          max_buy_price: 128.5,
          limit_up: 138.0,
          previous_close: 125.5,
          stock_return: 0,
          benchmark_return: 0.0241,
          relative_return: -0.0241,
          latest_bar_ms: BAR_1320_MS,
          checked_at: '2026-12-24 05:20:05',
          bar_source: 'shioaji_streaming',
          bar_error: null,
        },
        or15: {
          action: 'defer',
          reason: 'swing_entry_window_closed',
          conditions: { window: false },
          or_high: null,
          or_low: null,
          vwap: null,
          latest_bar_ms: null,
          checked_at: '2026-12-24 05:21:05',
          bar_source: null,
          bar_error: null,
        },
        allocator: null,
        last_blocker: {
          reason: 'swing_atr_waiting_first_signal',
          detail: 'intraday_check_defer',
          checked_at: '2026-12-24 05:20:06',
        },
      },
    },
    {
      symbol: '2820',
      name: '華票',
      execution_status: 'cancelled',
      watch_points: ['execution:cancelled:rod_cancelled'],
      ml_entry_price: 16.5,
      execution_preview: {
        entry_owner: 'or15-5m-orl8-20-v1',
        daily_assessment: {
          action: 'defer',
          reason: 'swing_atr_waiting_first_signal',
          atr_once: baseAtr,
          conditions: { ...baseConds, vwap: true },
          or_high: 16.8,
          or_low: 16.4,
          vwap: 16.55,
          signal_high: 16.65,
          signal_close: 16.6,
          quote_price: 16.6,
          max_buy_price: 17.05,
          limit_up: 18.15,
          previous_close: 16.5,
          stock_return: 0.0061,
          benchmark_return: 0.0241,
          relative_return: -0.018,
          latest_bar_ms: BAR_1320_MS,
          checked_at: '2026-12-24 05:20:06',
          bar_source: 'shioaji_streaming',
          bar_error: null,
        },
        or15: null,
        allocator: null,
        last_blocker: {
          reason: 'swing_atr_waiting_first_signal',
          detail: null,
          checked_at: '2026-12-24 05:20:07',
        },
      },
    },
    {
      symbol: '2633',
      name: '台灣高鐵',
      execution_status: 'cancelled',
      watch_points: ['execution:cancelled:rod_cancelled'],
      ml_entry_price: 29.2,
      execution_preview: {
        entry_owner: 'or15-5m-orl8-20-v1',
        daily_assessment: {
          action: 'defer',
          reason: 'swing_atr_waiting_first_signal',
          atr_once: baseAtr,
          conditions: baseConds,
          or_high: 29.6,
          or_low: 29.1,
          vwap: 29.35,
          signal_high: 29.3,
          signal_close: 29.25,
          quote_price: 29.25,
          max_buy_price: 30.05,
          limit_up: 32.1,
          previous_close: 29.2,
          stock_return: 0.0017,
          benchmark_return: 0.0241,
          relative_return: -0.0224,
          latest_bar_ms: BAR_1320_MS,
          checked_at: '2026-12-24 05:20:07',
          bar_source: 'shioaji_streaming',
          bar_error: null,
        },
        or15: null,
        allocator: null,
        last_blocker: {
          reason: 'swing_atr_waiting_first_signal',
          detail: null,
          checked_at: '2026-12-24 05:20:08',
        },
      },
    },
  ]
}

test('Part B + F1 12/24 3-stock fixture: all 3 cancelled-at-close stocks (even with newer waiting last_blocker) classify as 未觸發 with gate squares, ladder prices, and 3045 numbers', () => {
  const rows = make1224UnfilledFixture().map((it) => buildCompletedRow(it, null, CLOSE_MS))
  assert.equal(rows.length, 3)
  for (const row of rows) {
    assert.equal(postOutcome(row), 'untriggered', `${row.symbol} must be 未觸發, not 規則擋下`)
    assert.ok(row.orh != null && row.trigger != null, `${row.symbol} preserves trigger price for PriceLadder`)
    assert.ok(row.conditions.some((c) => c.tone === 'ok'), `${row.symbol} preserves checked gate squares`)
    assert.ok(!String(row.postSummary).includes('委託已取消'), `${row.symbol} must not fall back to 委託已取消`)
    assert.ok(!String(row.postSummary).includes('今天最高'), `${row.symbol} must never call last-bar high 今天最高`)
    assert.ok(!/[a-z]_[a-z]/.test(String(row.postSummary)), `${row.symbol} must not leak raw English code: ${row.postSummary}`)
  }

  const r3045 = rows[0]
  assert.equal(
    r3045.postSummary,
    '整天沒有出現進場訊號。13:20 時 125.5，未到觸發價 126.5；低於均價 125.72；漲幅 0%，輸 0050 的 +2.41%',
  )
  assert.ok(r3045.postSummary!.includes('125.5') && r3045.postSummary!.includes('126.5'))
  // 2820 passed VWAP, so only unpassed conditions (or_touch + relative_strength) appear.
  const r2820 = rows[1]
  assert.ok(r2820.postSummary!.includes('未到觸發價 16.8'))
  assert.ok(!r2820.postSummary!.includes('低於均價'), 'passed VWAP must not be listed')
  assert.ok(r2820.postSummary!.includes('輸 0050 的 +2.41%'))
})

test('Part B rule #5 + F1 + S1: 整天沒有出現 requires waiting+empty signals+>=13:15; weak_waiting (even with last_blocker) and morning stop use truthful phrasing', () => {
  const base = make1224UnfilledFixture()[0]
  const weakWaiting = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
      last_blocker: { reason: 'swing_second_breakout_waiting', detail: null, checked_at: '2026-12-24 05:20:09' },
      daily_assessment: {
        ...base.execution_preview.daily_assessment,
        reason: 'swing_second_breakout_waiting',
        atr_once: {
          policy: 'atr5-sma-second-breakout-s-v2',
          status: 'weak_waiting',
          reason: 'swing_second_breakout_waiting',
          priorHigh: 127.0,
          signals: [{ signalMs: Date.parse('2026-12-24T09:30:00+08:00') }],
        },
        conditions: { ...base.execution_preview.daily_assessment.conditions, atr_once: false },
      },
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(weakWaiting), 'untriggered')
  assert.ok(!weakWaiting.postSummary!.includes('整天沒有出現'), `weak_waiting must not say 整天沒有出現: ${weakWaiting.postSummary}`)
  assert.ok(weakWaiting.postSummary!.startsWith('最後一次檢查時（13:20）'), weakWaiting.postSummary ?? '')

  // S1: last check stopped in the morning (10:25 < 13:15) -> must say 「到 10:25 為止」, never 「整天」.
  const morningOnly = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
      daily_assessment: {
        ...base.execution_preview.daily_assessment,
        latest_bar_ms: BAR_1025_MS,
        checked_at: '2026-12-24 02:25:05',
      },
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(morningOnly), 'untriggered')
  assert.ok(!morningOnly.postSummary!.includes('整天沒有出現'), `morning-only check must not say 整天: ${morningOnly.postSummary}`)
  assert.ok(morningOnly.postSummary!.startsWith('到 10:25 為止沒有出現進場訊號'), morningOnly.postSummary ?? '')

  // S1 boundary: 13:14 uses 「到 13:14 為止」, 13:15 uses 「整天」.
  const at1314 = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
      daily_assessment: { ...base.execution_preview.daily_assessment, latest_bar_ms: BAR_1314_MS, checked_at: '2026-12-24 05:14:05' },
    },
  }, null, CLOSE_MS)
  assert.ok(!at1314.postSummary!.includes('整天沒有出現'), `13:14 must not say 整天: ${at1314.postSummary}`)
  assert.ok(at1314.postSummary!.startsWith('到 13:14 為止沒有出現進場訊號'), at1314.postSummary ?? '')

  const at1315 = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
      daily_assessment: { ...base.execution_preview.daily_assessment, latest_bar_ms: BAR_1315_MS, checked_at: '2026-12-24 05:15:05' },
    },
  }, null, CLOSE_MS)
  assert.ok(at1315.postSummary!.startsWith('整天沒有出現進場訊號。13:15 時'), at1315.postSummary ?? '')

  // Even if status==='waiting', missing signals array must not claim 整天沒有出現.
  const unknownSignals = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
      daily_assessment: {
        ...base.execution_preview.daily_assessment,
        atr_once: { policy: 'atr5-sma-first-signal-v1', status: 'waiting', reason: 'swing_atr_waiting_first_signal' },
      },
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(unknownSignals), 'untriggered')
  assert.ok(!unknownSignals.postSummary!.includes('整天沒有出現'))
  assert.ok(unknownSignals.postSummary!.startsWith('最後一次檢查時'))
})

test('F2 intraday parity with main: retryable reasons stay near/wait (never stop) and missing planned_allocation keeps plan=na during intraday', () => {
  const quote = { price: 1005, as_of: new Date(INTRADAY_MS - 5_000).toISOString(), reference_price: 1000 }
  const retryableReasons = [
    'l4_hard_risk_veto',
    'position_sector_cap',
    'position_correlation_cap',
    'position_correlation_waiting_exit',
    'wide_l5_spread',
    'thin_top_ask',
    'weak_l5_imbalance',
    'l5_depth_incomplete',
    'intraday_nav_marks_missing',
    'portfolio_risk_halt',
    'holding_risk_evidence_unavailable',
    'l4_target_met_or_cash_reserved',
    'p8_daily_loss',
    'p9_intraday_drawdown_halt',
    'risk_kill_switch_active',
    'paper_order_risk_blocked',
    'cash_limit',
    'execution_shadow_guard_blocked',
    'or15_limit_above_structure_max_buy',
    'or15_depth_fill_above_structure_max_buy',
  ]
  for (const reason of retryableReasons) {
    const row = buildSimRow({
      symbol: '2330',
      name: '台積電',
      execution_status: 'checked_waiting',
      ml_entry_price: 1000,
      planned_allocation: { target_weight: 0.1, locked: false, finalized_at: '2026-12-24T00:40:00Z' },
      execution_preview: {
        or15: {
          action: 'defer',
          reason,
          or_high: 1010,
          or_low: 990,
          vwap: 1002,
          max_buy_price: 1020,
          limit_up: 1100,
          previous_close: 1000,
          checked_at: '2026-12-24 02:14:00',
          conditions: { plan: true, ma60: true, opening_limit: true, atr_once: true, bars: true, or_touch: false },
        },
      },
    }, quote, INTRADAY_MS)
    assert.equal(row.status, 'near', `intraday retryable reason ${reason} must stay near, not stop`)
  }

  // Missing planned_allocation during intraday: plan gate must stay na (尚未檢查), never ok.
  const noPlanIntraday = buildSimRow({
    symbol: '2330',
    name: '台積電',
    execution_status: 'pending',
    ml_entry_price: 1000,
    planned_allocation: null,
    execution_preview: {
      or15: {
        action: 'defer',
        reason: 'swing_waiting_or_touch',
        or_high: 1010,
        checked_at: '2026-12-24 02:14:00',
        conditions: { plan: true, opening_limit: true, or_touch: false },
      },
    },
  }, quote, INTRADAY_MS)
  assert.equal(noPlanIntraday.conditions.find((c) => c.key === 'plan')?.tone, 'na')
})

test('F3 terminal watch_points priority: skipped/rejected/non-rod_cancelled use actual termination reason even when daily_assessment was waiting', () => {
  const base = make1224UnfilledFixture()[0]
  const restrictedSkipped = buildCompletedRow({
    ...base,
    execution_status: 'skipped',
    watch_points: ['execution:skipped:restricted_execution_gate:delisting_or_execution_block'],
  }, null, CLOSE_MS)
  assert.equal(postOutcome(restrictedSkipped), 'blocked')
  assert.equal(restrictedSkipped.postSummary, '官方交易限制（處置、下市等），不進場')

  const killSwitchCancelled = buildCompletedRow({
    ...base,
    execution_status: 'cancelled',
    watch_points: ['execution:cancelled:risk_kill_switch_active'],
  }, null, CLOSE_MS)
  assert.equal(postOutcome(killSwitchCancelled), 'blocked')
  assert.equal(killSwitchCancelled.postSummary, '系統總開關已啟動，暫停新倉')

  const oddLotSkipped = buildCompletedRow({
    ...base,
    execution_status: 'skipped',
    watch_points: ['execution:skipped:l4_odd_lot_book_not_ready'],
  }, null, CLOSE_MS)
  assert.equal(postOutcome(oddLotSkipped), 'data_missing')
  assert.equal(oddLotSkipped.postSummary, '資料不足，沒有檢查完：零股委託簿未就緒')
})

test('F4 reason mapping completeness, structure_max_buy numbers, odd-lot data_missing, and unmapped code handling', () => {
  const requiredF4Codes = [
    'risk_kill_switch_active',
    'l4_original_entry_price_or_deadline',
    'paper_order_risk_adjustment_below_lot',
    'or15_limit_above_structure_max_buy',
    'or15_depth_fill_above_structure_max_buy',
    'or15_depth_fill_below_structural_stop',
    'or15_fill_below_structural_stop',
    'or15_insufficient_net_reward_risk',
    'or15_fill_below_breakout_or_vwap',
    'authoritative_lot_book_mismatch',
    'execution_shadow_guard_blocked',
  ]
  for (const code of requiredF4Codes) {
    const label = humanEntryReason(code, '__MISSING__')
    assert.notEqual(label, '__MISSING__', `missing Chinese translation for ${code}`)
    assert.ok(!/[a-z]_[a-z]/.test(label), `leaked raw code for ${code}: ${label}`)
  }

  // *_structure_max_buy shows actual price + chase cap when numbers exist.
  for (const code of ['or15_limit_above_structure_max_buy', 'or15_depth_fill_above_structure_max_buy']) {
    const row = buildCompletedRow({
      symbol: '2330',
      name: '台積電',
      execution_status: 'cancelled',
      execution_preview: {
        daily_assessment: {
          action: 'defer',
          reason: code,
          quote_price: 129,
          max_buy_price: 128.5,
          or_high: 126.5,
          checked_at: '2026-12-24 03:10:00',
          conditions: { plan: true, opening_limit: true, chase: false },
        },
        allocator: null,
        last_blocker: null,
      },
    }, null, CLOSE_MS)
    assert.equal(postOutcome(row), 'blocked')
    assert.equal(row.postSummary, '超過追價上限：現價 129，上限 128.5')
  }

  // l4_odd_lot_book_not_ready in last_blocker classifies as data_missing (not blocked).
  const oddLotBlocker = buildCompletedRow({
    symbol: '2330',
    name: '台積電',
    execution_status: 'cancelled',
    execution_preview: {
      daily_assessment: { action: 'defer', reason: 'swing_atr_waiting_first_signal', checked_at: '2026-12-24 03:00:00', conditions: { plan: true, opening_limit: true } },
      last_blocker: { reason: 'l4_odd_lot_book_not_ready', detail: null, checked_at: '2026-12-24 03:05:00' },
      allocator: null,
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(oddLotBlocker), 'data_missing')
  assert.equal(oddLotBlocker.postSummary, '資料不足，沒有檢查完：零股委託簿未就緒')

  // Unmapped future code: shows explicit missing-translation copy on screen, raw code in title only.
  const unmapped = buildCompletedRow({
    symbol: '2330',
    name: '台積電',
    execution_status: 'cancelled',
    execution_preview: {
      daily_assessment: { action: 'defer', reason: 'future_unmapped_gate_v9', checked_at: '2026-12-24 03:00:00', conditions: { plan: true, opening_limit: true } },
      last_blocker: { reason: 'future_unmapped_gate_v9', detail: null, checked_at: '2026-12-24 03:05:00' },
      allocator: null,
    },
  }, null, CLOSE_MS)
  assert.equal(unmapped.postSummary, '原因代碼沒有中文說明')
  assert.ok(unmapped.postReasonTitle!.includes('future_unmapped_gate_v9'), unmapped.postReasonTitle ?? '')

  // F4 補 (a)+(b) + S2 rare intent codes: sanitized `-` and `;` watch_points + l4_in_plan_backfilled.
  for (const code of ['limit_up_chase', 'risk_requote_exhausted', 'l4_in_plan_backfilled', 'duplicate', 'paper_order_intents_missing', 'daily_plan_no_original_remainder']) {
    const label = humanEntryReason(code, '__MISSING__')
    assert.notEqual(label, '__MISSING__', `missing Chinese translation for ${code}`)
    assert.ok(!/[a-z]_[a-z]/.test(label), `leaked raw code for ${code}: ${label}`)
  }
  assert.equal(humanEntryReason('limit_up_chase-10.0%;limit=110', '__MISSING__'), '已達漲停，不追價')
  assert.equal(humanEntryReason('risk_requote_exhausted-red', '__MISSING__'), '市場風險重報價次數已用盡，今日不買')

  const base = make1224UnfilledFixture()[0]
  const limitUpSkipped = buildCompletedRow({
    ...base,
    execution_status: 'skipped',
    watch_points: ['execution:skipped:limit_up_chase-10.0%;limit=110'],
  }, null, CLOSE_MS)
  assert.equal(postOutcome(limitUpSkipped), 'blocked')
  assert.equal(limitUpSkipped.postSummary, '已達漲停，不追價（漲停價 110）')

  const requoteExhausted = buildCompletedRow({
    ...base,
    execution_status: 'skipped',
    watch_points: ['execution:skipped:risk_requote_exhausted-red'],
  }, null, CLOSE_MS)
  assert.equal(postOutcome(requoteExhausted), 'blocked')
  assert.equal(requoteExhausted.postSummary, '市場風險（紅燈）重報價已用盡，今日不買')

  const backfilledWithReview = buildCompletedRow({
    ...base,
    execution_status: 'cancelled',
    watch_points: ['execution:cancelled:l4_in_plan_backfilled:to=2330;weight=0.1;cutoff=11-30'],
    planned_allocation: {
      target_weight: 0,
      target_value: 0,
      original_target_weight: 0.1,
      original_target_value: 100000,
      review_reasons: ['in_plan_backfill_out:2330'],
      locked: false,
      finalized_at: '2026-12-24T00:40:00Z',
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(backfilledWithReview), 'blocked')
  assert.equal(backfilledWithReview.postSummary, '當日風控覆核將目標改為 0%：逾時未觸發，額度改配給 2330')

  const backfilledWithoutReview = buildCompletedRow({
    ...base,
    execution_status: 'cancelled',
    watch_points: ['execution:cancelled:l4_in_plan_backfilled:to=2330;weight=0.1;cutoff=11-30'],
    planned_allocation: null,
  }, null, CLOSE_MS)
  assert.equal(postOutcome(backfilledWithoutReview), 'blocked')
  assert.equal(backfilledWithoutReview.postSummary, '逾時未觸發，額度改配給 2330')
})

test('Part B rule #4: at most 3 unpassed conditions in gate order; full text kept in postReasonTitle', () => {
  const base = make1224UnfilledFixture()[0]
  const fourFailed = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
      last_blocker: null,
      daily_assessment: {
        ...base.execution_preview.daily_assessment,
        reason: 'swing_second_breakout_waiting',
        atr_once: {
          policy: 'atr5-sma-second-breakout-s-v2',
          status: 'weak_waiting',
          reason: 'swing_second_breakout_waiting',
          priorHigh: 127.0,
          signals: [{ signalMs: Date.parse('2026-12-24T09:30:00+08:00') }],
        },
        conditions: {
          plan: true,
          ma60: false, // record-only, never counted as failed
          opening_limit: true,
          atr_once: false, // #1
          bars: true,
          or_touch: false, // #2
          vwap: false, // #3
          relative_strength: false, // #4 (only in title, not in visible 3-item summary)
          window: true,
          quote: true,
          buy_limit: true,
          chase: true,
          position: true,
        },
      },
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(fourFailed), 'untriggered')
  assert.equal(fourFailed.postSummary!.split('；').length, 3, `max 3 clauses in visible summary: ${fourFailed.postSummary}`)
  assert.ok(!fourFailed.postSummary!.includes('輸 0050'), '4th failed condition omitted from compact summary')
  assert.equal(fourFailed.postReasonTitle!.split('；').length, 4, `all 4 clauses in title: ${fourFailed.postReasonTitle}`)
  assert.ok(fourFailed.postReasonTitle!.includes('輸 0050'), '4th failed condition kept in title')
})

test('Part B all 5 PostOutcome categories: blocked (chase / account halt / allocator), data_missing, previewError, filled, trig', () => {
  assert.deepEqual(Object.keys(POST_OUTCOME_LABEL).sort(), ['blocked', 'data_missing', 'filled', 'trig', 'untriggered'])

  const chaseBlocked = buildCompletedRow({
    symbol: '2330',
    name: '台積電',
    execution_status: 'cancelled',
    execution_preview: {
      daily_assessment: {
        action: 'defer',
        reason: 'swing_chase_limit',
        quote_price: 129,
        max_buy_price: 128.5,
        or_high: 126.5,
        conditions: { plan: true, opening_limit: true, bars: true, or_touch: true, vwap: true, relative_strength: true, chase: false },
        checked_at: '2026-12-24 03:10:00',
      },
      allocator: null,
      last_blocker: null,
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(chaseBlocked), 'blocked')
  assert.equal(chaseBlocked.postSummary, '超過追價上限：現價 129，上限 128.5')

  const riskHalted = buildCompletedRow({
    symbol: '2317',
    name: '鴻海',
    execution_status: 'cancelled',
    execution_preview: {
      daily_assessment: { action: 'pass', reason: 'swing_or15_vwap_relative_strength', checked_at: '2026-12-24 02:00:00', conditions: { plan: true, opening_limit: true } },
      last_blocker: { reason: 'p8_daily_loss', detail: null, checked_at: '2026-12-24 02:00:01' },
      allocator: null,
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(riskHalted), 'blocked')
  assert.equal(riskHalted.postSummary, '當日虧損達上限，暫停新倉')

  const cashReserved = buildCompletedRow({
    symbol: '2454',
    name: '聯發科',
    execution_status: 'cancelled',
    execution_preview: {
      daily_assessment: { action: 'pass', reason: 'swing_or15_vwap_relative_strength', checked_at: '2026-12-24 02:00:00', conditions: { plan: true, opening_limit: true } },
      last_blocker: { reason: 'l4_target_met_or_cash_reserved', detail: null, checked_at: '2026-12-24 02:00:01' },
      allocator: null,
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(cashReserved), 'blocked')
  assert.equal(cashReserved.postSummary, '已達 L4 目標或保留現金')

  const missingQuote = buildCompletedRow({
    symbol: '2881',
    name: '富邦金',
    execution_status: 'cancelled',
    execution_preview: {
      last_or15_assessment: {
        action: 'defer',
        reason: 'swing_fresh_execution_quote_missing',
        conditions: { plan: true, opening_limit: true, bars: true, or_touch: true, vwap: true, relative_strength: true, quote: false },
        checked_at: '2026-12-24 04:05:00',
      },
      allocator: null,
      last_blocker: null,
    },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(missingQuote), 'data_missing')
  assert.match(missingQuote.postSummary ?? '', /^資料不足，沒有檢查完：/)
  assert.ok(!/[a-z]_[a-z]/.test(missingQuote.postSummary ?? ''))

  const previewErr = buildCompletedRow({
    symbol: '3045',
    name: '台灣大',
    execution_status: 'cancelled',
    execution_preview: null,
    execution_preview_error: true,
  }, null, CLOSE_MS)
  assert.equal(postOutcome(previewErr), 'data_missing')
  assert.equal(previewErr.postSummary, '原因讀取失敗')
  assert.equal(previewErr.blockerText, '原因讀取失敗')

  const filled = buildCompletedRow({
    symbol: '2308',
    name: '台達電',
    execution_status: 'filled',
    today_fills: { shares: 1000, average_price: 410.5 },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(filled), 'filled')
  assert.equal(filled.postSummary, null)

  const trig = buildSimRow({
    symbol: '2382',
    name: '廣達',
    execution_status: 'submitted',
    execution_preview: {
      or15: { action: 'pass', reason: 'swing_or15_vwap_relative_strength', or_high: 290, checked_at: '2026-12-24 02:00:00' },
      allocator: null,
    },
  }, { price: 291, as_of: new Date(CLOSE_MS - 5_000).toISOString() }, CLOSE_MS)
  assert.equal(postOutcome(trig), 'trig')
})

test('Part B UI contract: SimRoom renders 資料不足 KPI, 未成交 fill text, postmarket PriceLadder, and keeps intraday BlockerCell intact', () => {
  const simroom = readFileSync(new URL('../components/simroom/SimRoom.tsx', import.meta.url), 'utf8')
  const css = readFileSync(new URL('../components/simroom/simroom.css', import.meta.url), 'utf8')
  assert.ok(simroom.includes('資料不足 <b>{outcomes.data_missing}</b>'), 'postmarket KPI strip includes 資料不足')
  assert.ok(simroom.includes('>未成交</span>'), 'unfilled postmarket rows say 未成交 instead of bare dash')
  assert.ok(simroom.includes('<BlockerCell row={row} post={post} />'), 'BlockerCell switches to postSummary only in postmarket')
  assert.ok(!simroom.includes('row.completed ? <span className="text-muted-foreground">—</span> : <PriceLadder'), 'completed rows draw PriceLadder when trigger exists')
  assert.ok(css.includes('overflow-wrap: anywhere'), 'postmarket reason wraps cleanly on mobile without truncation')
})
