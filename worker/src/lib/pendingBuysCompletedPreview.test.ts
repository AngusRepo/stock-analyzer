import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { paper } from '../routes/paper'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { formatExecutionStatusEvent } from './executionEvent'
import { evaluatePreTradeExecution } from './preTradeExecutionPolicy'
import { buildCompletedRow, postOutcome } from '../../../frontend/src/lib/simroomModel'

const PAPER_SCHEMA = readFileSync('domain-schemas/paper.sql', 'utf8')

function seedPendingBuyRun(sql: DatabaseSync, tradeDate: string) {
  sql.prepare(`INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count, created_at)
    VALUES (101, ?, '2026-12-23', 'ready', 'completed', 4, '2026-12-24 00:40:00')`).run(tradeDate)
  const insertItem = sql.prepare(`INSERT INTO pending_buy_items
    (run_id, symbol, name, signal, confidence, ml_entry_price, reason, watch_points_json, execution_status)
    VALUES (101, ?, ?, 'BUY', 0.8, ?, 'l4_plan', ?, ?)`)
  // 1 active pending buy + 3 completed (cancelled) buys (12/24 structure: 3045, 2820, 2633).
  insertItem.run('2330', '台積電', 1000, JSON.stringify(['l4_plan:plan-1224']), 'pending')
  insertItem.run('3045', '台灣大', 125.5, JSON.stringify(['l4_plan:plan-1224', 'execution:cancelled:rod_cancelled']), 'cancelled')
  insertItem.run('2820', '華票', 16.5, JSON.stringify(['l4_plan:plan-1224', 'execution:cancelled:rod_cancelled']), 'cancelled')
  insertItem.run('2633', '台灣高鐵', 29.2, JSON.stringify(['l4_plan:plan-1224', 'execution:cancelled:rod_cancelled']), 'cancelled')
}

function seedExecutionEvents(sql: DatabaseSync, tradeDate: string) {
  const insertEvent = sql.prepare(`INSERT INTO paper_execution_events
    (account_id, trade_date, symbol, event_type, status, reason, detail_json, source, created_at)
    VALUES (1, ?, ?, 'intraday_technical_decision', 'defer', ?, ?, 'or15-5m-orl8-20-v1', ?)`)
  insertEvent.run(
    tradeDate,
    '3045',
    'swing_atr_waiting_first_signal',
    JSON.stringify({
      signal: {
        action: 'defer',
        reason: 'swing_atr_waiting_first_signal',
        orHigh: 126.5,
        orLow: 125.0,
        vwap: 125.72,
        signalHigh: 125.5,
        signalClose: 125.5,
        quotePrice: 125.5,
        maxBuyPrice: 128.5,
        limitUp: 138.0,
        previousClose: 125.5,
        stockReturn: 0,
        benchmarkReturn: 0.0241,
        relativeReturn: -0.0241,
        latestBarMs: Date.parse('2026-12-24T13:20:00+08:00'),
        atrOnce: { policy: 'atr5-sma-second-breakout-s-v2', status: 'waiting', reason: 'swing_atr_waiting_first_signal', signals: [] },
        conditions: { plan: true, ma60: true, opening_limit: true, bars: true, or_touch: false, vwap: false, relative_strength: false },
      },
    }),
    '2026-12-24 05:20:05',
  )
  insertEvent.run(
    tradeDate,
    '2820',
    'swing_atr_waiting_first_signal',
    JSON.stringify({
      signal: {
        action: 'defer',
        reason: 'swing_atr_waiting_first_signal',
        orHigh: 16.8,
        vwap: 16.55,
        signalHigh: 16.65,
        signalClose: 16.6,
        atrOnce: { policy: 'atr5-sma-second-breakout-s-v2', status: 'waiting', reason: 'swing_atr_waiting_first_signal', signals: [] },
        conditions: { plan: true, opening_limit: true, bars: true, or_touch: false, vwap: true, relative_strength: false },
      },
    }),
    '2026-12-24 05:20:06',
  )
  insertEvent.run(
    tradeDate,
    '2330',
    'swing_waiting_or_touch',
    JSON.stringify({
      signal: {
        action: 'defer',
        reason: 'swing_waiting_or_touch',
        orHigh: 1010,
        vwap: 1002,
        signalHigh: 1005,
        signalClose: 1004,
        conditions: { plan: true, opening_limit: true, bars: true, or_touch: false, vwap: true, relative_strength: true },
      },
    }),
    '2026-12-24 05:20:04',
  )
}

test('Part B: GET /pending-buys attaches execution_preview to completedBuys via ONE combined query (union of pending + completed symbols)', async () => {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-24'
  const origNow = Date.now
  Date.now = () => Date.parse('2026-12-24T14:00:00+08:00')
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = 'or15-5m-orl8-20-v1'
    seedPendingBuyRun(f.sqls.paper, tradeDate)
    seedExecutionEvents(f.sqls.paper, tradeDate)

    let previewSqlCount = 0
    const origPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
    f.env.PAPER_DB.prepare = ((query: string) => {
      if (query.includes('WITH candidate_events AS') && query.includes('paper_execution_events')) {
        previewSqlCount += 1
      }
      return origPrepare(query)
    }) as typeof f.env.PAPER_DB.prepare

    const res = await withPaperExecutionScope(f.ports, async () => await paper.request('/pending-buys', { headers: { Authorization: 'Bearer fixture-only' } }, f.env))
    assert.equal(res.result.status, 200)
    const body = await res.result.json() as any

    assert.equal(previewSqlCount, 1, 'execution previews for pendingBuys and completedBuys MUST run in ONE combined SQL query')
    assert.equal(body.execution_preview_error, false)
    assert.equal(body.pendingBuys.length, 1)
    assert.equal(body.completedBuys.length, 3)

    const p2330 = body.pendingBuys.find((x: any) => x.symbol === '2330')
    assert.equal(p2330?.execution_preview?.daily_assessment?.or_high, 1010)

    const c3045 = body.completedBuys.find((x: any) => x.symbol === '3045')
    assert.ok(c3045?.execution_preview, 'completedBuys[3045] must carry execution_preview')
    assert.equal(c3045.execution_preview.daily_assessment?.reason, 'swing_atr_waiting_first_signal')
    assert.equal(c3045.execution_preview.daily_assessment?.or_high, 126.5)
    assert.equal(c3045.execution_preview.daily_assessment?.signal_high, 125.5)
    assert.equal(c3045.execution_preview.daily_assessment?.vwap, 125.72)
    assert.deepEqual(c3045.execution_preview.daily_assessment?.atr_once?.signals, [])

    const c2820 = body.completedBuys.find((x: any) => x.symbol === '2820')
    assert.equal(c2820?.execution_preview?.daily_assessment?.or_high, 16.8)
  } finally {
    Date.now = origNow
    f.close()
  }
})

test('Part B: when execution preview query fails, /pending-buys surfaces execution_preview_error=true (fail-closed)', async () => {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-24'
  const origNow = Date.now
  Date.now = () => Date.parse('2026-12-24T14:00:00+08:00')
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = 'or15-5m-orl8-20-v1'
    seedPendingBuyRun(f.sqls.paper, tradeDate)

    const origPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
    f.env.PAPER_DB.prepare = ((query: string) => {
      if (query.includes('WITH candidate_events AS') && query.includes('paper_execution_events')) {
        return {
          bind: () => ({
            all: async () => { throw new Error('d1_preview_failed') },
          }),
        } as any
      }
      return origPrepare(query)
    }) as typeof f.env.PAPER_DB.prepare

    const res = await withPaperExecutionScope(f.ports, async () => await paper.request('/pending-buys', { headers: { Authorization: 'Bearer fixture-only' } }, f.env))
    assert.equal(res.result.status, 200)
    const body = await res.result.json() as any
    assert.equal(body.execution_preview_error, true)
    for (const item of [...body.pendingBuys, ...body.completedBuys]) {
      assert.equal(item.execution_preview, null)
      assert.equal(item.execution_preview_error, true)
    }
  } finally {
    Date.now = origNow
    f.close()
  }
})

test('Part A: GET /api/paper/gate-calibration route is removed (returns 404)', async () => {
  const f = l4NativeFixture()
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'
    const res = await paper.request('/gate-calibration', { headers: { Authorization: 'Bearer fixture-only' } }, f.env)
    assert.equal(res.status, 404)
  } finally {
    f.close()
  }
})

test('Part B EXPLAIN: combined union preview SQL uses trade_date index with 0 SCAN', () => {
  const db = new DatabaseSync(':memory:')
  const table = PAPER_SCHEMA.match(/CREATE TABLE IF NOT EXISTS paper_execution_events \([\s\S]*?\n\);/)
  assert.ok(table)
  db.exec(table[0])
  for (const [ddl] of PAPER_SCHEMA.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS \w+\s+ON paper_execution_events\b[^;]*;/g)) db.exec(ddl)
  const previewSrc = readFileSync('src/lib/pendingBuyExecutionPreview.ts', 'utf8')
  const match = previewSrc.match(/prepare\(`\s*(WITH candidate_events AS[\s\S]*?ORDER BY id ASC)\s*`\)/)
  assert.ok(match)
  const sql = match[1].replaceAll('${placeholders}', '?,?,?,?')
  const plan = db.prepare('EXPLAIN QUERY PLAN ' + sql).all(
    1, '2026-12-24', '2330', '3045', '2820', '2633',
    1, '2026-12-24', '2330', '3045', '2820', '2633',
  ).map((r: any) => String(r.detail))
  assert.doesNotMatch(plan.join(' | '), /\bSCAN paper_execution_events\b/)
  const searches = plan.filter((d) => /SEARCH paper_execution_events USING INDEX idx_paper_execution_events_date \(trade_date=\?/.test(d))
  assert.equal(searches.length, 2, plan.join(' | '))
  db.close()
})

test('F1 Worker->Frontend E2E: real execution_blocked waiting-signal events written by paperEntryTasks never turn into 規則擋下', async () => {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-24'
  const origNow = Date.now
  Date.now = () => Date.parse('2026-12-24T14:00:00+08:00')
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = 'or15-5m-orl8-20-v1'
    seedPendingBuyRun(f.sqls.paper, tradeDate)
    seedExecutionEvents(f.sqls.paper, tradeDate)

    // Replicate exact Worker paperEntryTasks writes: execution_blocked with waiting-signal reason 1s after intraday_technical_decision.
    await withPaperExecutionScope(f.ports, async () => {
      await recordPaperExecutionEvent(f.env, {
        tradeDate,
        symbol: '3045',
        side: 'buy',
        eventType: 'pending_buy',
        status: 'execution_blocked',
        reason: 'swing_atr_waiting_first_signal',
        detail: { stage: 'intraday_check' },
        pendingRunId: 101,
        source: 'intraday_check',
      })
      await recordPaperExecutionEvent(f.env, {
        tradeDate,
        symbol: '2820',
        side: 'buy',
        eventType: 'pending_buy',
        status: 'execution_blocked',
        reason: 'swing_second_breakout_waiting',
        detail: { stage: 'intraday_check' },
        pendingRunId: 101,
        source: 'intraday_check',
      })
    })
    // Also verify a genuine earlier blocker on 2633 is NOT clobbered by a later waiting-signal execution_blocked event.
    f.sqls.paper.prepare(`INSERT INTO paper_execution_events
      (account_id, trade_date, symbol, event_type, status, reason, detail_json, source, created_at)
      VALUES (1, ?, '2633', 'paper_order', 'blocked', 'p8_daily_loss', '{}', 'p8_daily_nav', '2026-12-24 02:10:00')`).run(tradeDate)
    f.sqls.paper.prepare(`INSERT INTO paper_execution_events
      (account_id, trade_date, symbol, event_type, status, reason, detail_json, source, created_at)
      VALUES (1, ?, '2633', 'pending_buy', 'execution_blocked', 'swing_atr_waiting_first_signal', '{}', 'intraday_check', '2026-12-24 05:20:09')`).run(tradeDate)

    const res = await withPaperExecutionScope(f.ports, async () => await paper.request('/pending-buys', { headers: { Authorization: 'Bearer fixture-only' } }, f.env))
    assert.equal(res.result.status, 200)
    const body = await res.result.json() as any

    const c3045 = body.completedBuys.find((x: any) => x.symbol === '3045')
    assert.equal(c3045.execution_preview.last_blocker ?? null, null, 'SQL must filter swing_atr_waiting_first_signal out of last_blocker')
    const row3045 = buildCompletedRow(c3045, null, Date.parse('2026-12-24T13:45:00+08:00'))
    assert.equal(postOutcome(row3045), 'untriggered')
    assert.equal(
      row3045.postSummary,
      '整天沒有出現進場訊號。13:20 時 125.5，未到觸發價 126.5；低於均價 125.72；漲幅 0%，輸 0050 的 +2.41%',
    )

    const c2820 = body.completedBuys.find((x: any) => x.symbol === '2820')
    assert.equal(c2820.execution_preview.last_blocker ?? null, null, 'SQL must filter swing_second_breakout_waiting out of last_blocker')
    const row2820 = buildCompletedRow(c2820, null, Date.parse('2026-12-24T13:45:00+08:00'))
    assert.equal(postOutcome(row2820), 'untriggered')

    const c2633 = body.completedBuys.find((x: any) => x.symbol === '2633')
    assert.equal(c2633.execution_preview.last_blocker?.reason, 'p8_daily_loss', 'genuine earlier blocker must survive later waiting-signal event')
    const row2633 = buildCompletedRow(c2633, null, Date.parse('2026-12-24T13:45:00+08:00'))
    assert.equal(postOutcome(row2633), 'blocked')
    assert.equal(row2633.postSummary, '當日虧損達上限，暫停新倉')
  } finally {
    Date.now = origNow
    f.close()
  }
})

test('F4 補 (a)+(b) Worker->Frontend E2E: real evaluatePreTradeExecution & formatExecutionStatusEvent produce Chinese postmarket reasons', () => {
  const policy = {
    maxQuoteAgeMs: 90_000,
    maxRetries: 3,
    requoteDiscount: 0.99,
    requoteDeviationMax: 0.05,
    requoteStopFallback: 0.92,
    chaseLimitPct: 0.03,
  } as any
  const closeMs = Date.parse('2026-12-24T13:45:00+08:00')

  // (a1) limit_up_chase produced by real evaluatePreTradeExecution -> formatExecutionStatusEvent (converts ':' to '-')
  const limitUpDecision = evaluatePreTradeExecution({
    symbol: '2330',
    quoteSource: 'shioaji',
    currentPrice: 110,
    previousClose: 100,
    entryPrice: 105,
    originalEntry: 105,
    retryCount: 0,
    marketRiskLevel: 'green',
    quoteAgeMs: 5_000,
    policy,
  })
  assert.equal(limitUpDecision.action, 'SKIP')
  const limitUpWp = formatExecutionStatusEvent('skipped', limitUpDecision.reason)
  assert.equal(limitUpWp, 'execution:skipped:limit_up_chase-10.0%;limit=110')
  const limitUpRow = buildCompletedRow({
    symbol: '2330',
    name: '台積電',
    execution_status: 'skipped',
    watch_points: [limitUpWp],
  }, null, closeMs)
  assert.equal(postOutcome(limitUpRow), 'blocked')
  assert.equal(limitUpRow.postSummary, '已達漲停，不追價（漲停價 110）')

  // (a2) risk_requote_exhausted produced by real evaluatePreTradeExecution -> formatExecutionStatusEvent
  const requoteDecision = evaluatePreTradeExecution({
    symbol: '2317',
    quoteSource: 'shioaji',
    currentPrice: 102,
    previousClose: 100,
    entryPrice: 101,
    originalEntry: 101,
    retryCount: 3,
    marketRiskLevel: 'red',
    quoteAgeMs: 5_000,
    policy,
  })
  assert.equal(requoteDecision.action, 'SKIP')
  const requoteWp = formatExecutionStatusEvent('skipped', requoteDecision.reason)
  assert.equal(requoteWp, 'execution:skipped:risk_requote_exhausted-red')
  const requoteRow = buildCompletedRow({
    symbol: '2317',
    name: '鴻海',
    execution_status: 'skipped',
    watch_points: [requoteWp],
  }, null, closeMs)
  assert.equal(postOutcome(requoteRow), 'blocked')
  assert.equal(requoteRow.postSummary, '市場風險（紅燈）重報價已用盡，今日不買')

  // (b) l4_in_plan_backfilled produced by real formatExecutionStatusEvent (matches paperEntryTasks.ts:1614)
  const backfillWp = formatExecutionStatusEvent('cancelled', 'l4_in_plan_backfilled', 'to=2330;weight=0.1;cutoff=11:30')
  assert.equal(backfillWp, 'execution:cancelled:l4_in_plan_backfilled:to=2330;weight=0.1;cutoff=11-30')

  const backfillWithReview = buildCompletedRow({
    symbol: '3045',
    name: '台灣大',
    execution_status: 'cancelled',
    watch_points: [backfillWp],
    planned_allocation: {
      target_weight: 0,
      target_value: 0,
      original_target_weight: 0.1,
      original_target_value: 100000,
      review_reasons: ['in_plan_backfill_out:2330'],
      locked: false,
      finalized_at: '2026-12-24T00:40:00Z',
    },
  }, null, closeMs)
  assert.equal(postOutcome(backfillWithReview), 'blocked')
  assert.equal(backfillWithReview.postSummary, '當日風控覆核將目標改為 0%：逾時未觸發，額度改配給 2330')

  const backfillNoReview = buildCompletedRow({
    symbol: '3045',
    name: '台灣大',
    execution_status: 'cancelled',
    watch_points: [backfillWp],
    planned_allocation: null,
  }, null, closeMs)
  assert.equal(postOutcome(backfillNoReview), 'blocked')
  assert.equal(backfillNoReview.postSummary, '逾時未觸發，額度改配給 2330')
})
