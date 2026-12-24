import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { buildCompletedRow, buildSimRow, postOutcome, POST_OUTCOME_LABEL } from './simroomModel'

const CLOSE_MS = Date.parse('2026-12-24T13:45:00+08:00')
const BAR_1320_MS = Date.parse('2026-12-24T13:20:00+08:00')

// 12/24 正式結構固定測試資料（僅含代號、原因、價格與比例；不含任何金額、股數、NAV）。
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
        last_blocker: null,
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
        last_blocker: null,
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
        last_blocker: null,
      },
    },
  ]
}

test('Part B 12/24 3-stock fixture: all 3 cancelled-at-close stocks classify as 未觸發 with gate squares, ladder prices, and 3045 numbers', () => {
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

test('Part B rule #5: 整天沒有出現 is ONLY allowed when atr_once.status===waiting AND signals is empty', () => {
  const base = make1224UnfilledFixture()[0]
  const weakWaiting = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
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

test('Part B rule #4: at most 3 unpassed conditions in gate order; full text kept in postReasonTitle', () => {
  const base = make1224UnfilledFixture()[0]
  const fourFailed = buildCompletedRow({
    ...base,
    execution_preview: {
      ...base.execution_preview,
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

  // 1) blocked: chase limit with actual value + threshold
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

  // 2) blocked: last_blocker (risk halt / allocator / sector cap)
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

  // 3) data_missing: missing quote / missing minute bars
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

  // 4) preview query failed: fail-closed「原因讀取失敗」, never「委託已取消」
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

  // 5) filled: unchanged
  const filled = buildCompletedRow({
    symbol: '2308',
    name: '台達電',
    execution_status: 'filled',
    today_fills: { shares: 1000, average_price: 410.5 },
  }, null, CLOSE_MS)
  assert.equal(postOutcome(filled), 'filled')
  assert.equal(filled.postSummary, null)

  // 6) trig: submitted / triggered live row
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
