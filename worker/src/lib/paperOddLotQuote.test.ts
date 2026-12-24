import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { batchGetIntradayOHLC, orderbookDiagnosticFields } from './paperIntradayData'
import { pollIntradayStopLoss } from './paperExitTasks'
import { checkL4RotationGate } from './l4RotationGate'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { replacePendingBuyState } from './pendingBuyStore'
import { L4_ENTRY_CONTINUATION_UNTIL_NOTE } from './l4EntryContinuation'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'

// HOLDING-ODDLOT-503-DIAG-1130: the proxy's 503 bodies, as FastAPI sends them ({detail: payload}).
const STALE_ODD_BOOK = {
  status: 'stale_depth', symbol: '2206', lot_type: 'odd_lot', depth_available: false, message: null,
  confirmation_mode: 'stream_book_price_disagrees_with_tick', quote_age_ms: null, symbol_confirmation_age_ms: 4200,
  source_age_ms: 4300, stream_heartbeat_age_ms: 120, max_quote_age_ms: 1500, bidask_subscribed: true,
  bid_levels: 5, ask_levels: 5, bidask_event_count: 812, session_epoch: 7,
}
const STALE_TICK = { status: 'stale_tick', quote_age_ms: 45_000, max_quote_age_ms: 30_000, session_epoch: 7 }

function proxy503(calls: string[]) {
  return async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    calls.push(url.replace('https://fixture.invalid', '') + (init?.body ? ' ' + String(init.body) : ''))
    if (url.endsWith('/orderbooks')) return Response.json({ detail: { status: 'empty', count: 0, error_count: 1, data: {},
      errors: { '2206': STALE_ODD_BOOK }, lot_type: 'odd_lot' } }, { status: 503 })
    if (url.includes('/orderbook/2206')) return Response.json({ detail: STALE_ODD_BOOK }, { status: 503 })
    if (url.endsWith('/snapshots') || url.endsWith('/quotes'))
      return Response.json({ status: 'empty', count: 0, error_count: 1, data: {}, errors: { '2206': STALE_TICK } })
    throw new Error('unexpected_fetch:' + url)
  }
}

test('HOLDING-ODDLOT-503-DIAG: an odd-lot 503 reports its proxy reason, lot type and confirmation mode', async () => {
  const f = l4NativeFixture(), calls: string[] = []
  f.ports.fetchFrozen = proxy503(calls)
  const orderbook: string[] = [], monitoring: string[] = []
  try {
    const quotes = (await withPaperExecutionScope(f.ports, () => batchGetIntradayOHLC(['2206'], {
      SHIOAJI_PROXY_URL: 'https://fixture.invalid', requireBrokerQuote: true, marketDataLotType: 'odd_lot',
      onOrderbookDiagnostic: (_symbol, diagnostic) => orderbook.push(diagnostic),
      onMonitoringQuoteDiagnostic: (_symbol, diagnostic) => monitoring.push(diagnostic),
    }))).result
    assert.equal(quotes.size, 0, 'no quote is invented')
    // Structured batch 503 with per-symbol errors skips single-symbol retry, reporting the reason once.
    assert.equal(orderbook.length, 1)
    assert.ok(!calls.some((call) => call.includes('/orderbook/2206')), 'structured 503 must not retry single /orderbook/2206')
    for (const diagnostic of orderbook) {
      const fields = orderbookDiagnosticFields(diagnostic)
      assert.equal(fields.status, 'stale_depth')
      assert.equal(fields.lot_type, 'odd_lot')
      assert.equal(fields.confirmation_mode, 'stream_book_price_disagrees_with_tick')
      assert.equal(fields.symbol_confirmation_age, '4200')
      assert.equal(fields.bidask_subscribed, 'true')
    }
    assert.ok(monitoring.length > 0)
    assert.equal(orderbookDiagnosticFields(monitoring[0]).status, 'monitoring_stale_tick')
    assert.equal(orderbookDiagnosticFields(monitoring[0]).age, '45000')
    // A transport failure without a body still names the lot it was reading.
    assert.deepEqual(orderbookDiagnosticFields('2206:batch_fetch_failed;lot_type=odd_lot'), { status: 'batch_fetch_failed', lot_type: 'odd_lot' })
  } finally { f.close() }
})

test('HOLDING-ODDLOT-503-DIAG: the holding event records the 503 reason; the poll stays fail-closed', async () => {
  const f = l4NativeFixture(), calls: string[] = []
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.ports.nowMs = Date.parse('2026-09-14T10:50:00+08:00')
  f.ports.fetchFrozen = proxy503(calls)
  f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost) VALUES(1,'2206','odd holding',938,38)")
  const risk: any = { halt: false, maxPositionPct: .25, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 }
  try {
    const result = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))).result
    assert.deepEqual(result, { status: 'partial', positions: 1, quoted: 0, missing_symbols: ['2206'] })
    assert.ok(calls.some(call => call.startsWith('/orderbooks') && call.includes('"lot_type":"odd_lot"')))
    assert.ok(!calls.some(call => call.includes('/orderbook/2206')), 'structured 503 must not retry single /orderbook/2206')
    const rows = f.sqls.paper.prepare("SELECT symbol,status,detail_json FROM paper_execution_events WHERE reason='holding_authoritative_market_data_unavailable'").all() as any[]
    assert.equal(rows.length, 1)
    assert.equal(rows[0].status, 'blocked')
    const detail = JSON.parse(rows[0].detail_json)
    assert.equal(detail.required_lot_type, 'odd_lot')
    assert.equal(detail.contract_bypass_allowed, false)
    assert.equal(detail.proxy_reason, 'stale_depth')
    assert.equal(detail.proxy_confirmation_mode, 'stream_book_price_disagrees_with_tick')
    assert.equal(detail.monitoring_reason, 'monitoring_stale_tick')
    // 1 batch orderbook 503 diagnostic + monitoring diagnostics (/snapshots, /quotes); no duplicate single-GET orderbook diagnostic.
    assert.ok(detail.quote_diagnostics.length >= 2 && detail.quote_diagnostics.length <= 8)
    assert.ok(detail.quote_diagnostics.every((d: string) => d.startsWith('2206:')))
  } finally { f.close() }
})

test('HOLDING-ODDLOT-503-DIAG: a quoted holding writes no missing-quote event', async () => {
  const f = l4NativeFixture()
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.ports.nowMs = Date.parse('2026-09-14T10:50:00+08:00')
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input), time = new Date(f.ports.nowMs).toISOString()
    const odd = String(init?.body ?? '').includes('odd_lot') || url.includes('lot_type=odd_lot')
    const quote = { symbol: '2206', status: 'ok', source_time: time, received_at: time, confirmed_at: time, quote_age_ms: 0, source_age_ms: 0,
      lot_type: odd ? 'odd_lot' : 'board_lot', last: 38, price: 38, open: 38, high: 38.5, low: 37.5, reference_price: 38, total_volume: 1000,
      bid_prices: [37.95, 37.9, 37.85, 37.8, 37.75], ask_prices: [38, 38.05, 38.1, 38.15, 38.2],
      bid_volumes: [500, 500, 500, 500, 500], ask_volumes: [500, 500, 500, 500, 500] }
    if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2206': quote } })
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
    return new Response('not seeded', { status: 404 })
  }
  f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date) VALUES(1,'2206','odd holding',938,38,38,'2026-09-11')")
  const risk: any = { halt: false, maxPositionPct: .25, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 }
  try {
    const result = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))).result
    assert.equal(result.status, 'ok')
    assert.deepEqual(result.missing_symbols, [])
    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_execution_events WHERE reason='holding_authoritative_market_data_unavailable'").get()?.n, 0)
  } finally { f.close() }
})

test('ROTGATE-ODDLOT-QUOTE: an odd-lot remainder is prepared on the broker odd-lot book', async () => {
  // Same sealed rotation as L4-FILL-WINDOW-EXTEND, but the replacement's remainder is 500 shares: an odd lot.
  const f = l4NativeFixture(), day = '2026-10-16', at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'a'.repeat(64), until = at('13:20'), reads: string[] = []
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input), time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    reads.push(url.replace('https://fixture.invalid', '') + (odd ? ':odd' : ''))
    // The proxy's lot-less monitoring quote: what the gate read before the fix. It has no odd-lot book.
    const monitoring = { symbol: '2327', last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100000,
      bid: 100.5, ask: 101, ts: time }
    const book = { symbol: '2327', status: 'ok', source_time: time, received_at: time, confirmed_at: time, quote_age_ms: 0, source_age_ms: 0,
      lot_type: odd ? 'odd_lot' : 'board_lot', last: 101, price: 101, bid_prices: [100.5, 100, 99.9, 99.8, 99.7], ask_prices: [101, 101.5, 102, 102.5, 103],
      bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000) }
    if (url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2327': monitoring } })
    if (url.endsWith('/orderbooks')) return Response.json({ data: { '2327': book } })
    if (url.includes('/orderbook/')) return Response.json({ data: book })
    if (url.includes('/snapshot/')) return Response.json({ data: monitoring })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    throw new Error('unseeded_native_source:' + url)
  }
  const base: any = { schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
    signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
    nav_at_decision: 1e6, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2327': .125 }, targets: { '2327': { weight: .125, current_weight: 0, locked: false, expected_return_gross: .03 } },
    constraints: { exposure_cap: .45, name_cap: .125, min_weight: .03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' } }
  const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)
  const open = at('09:00'), bars = [100, 100, 100, 101].flatMap((close, n) => Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })))
  const signal: any = { tradeDate: day, nowMs: at('09:20'), label: 'start', bars, benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
    quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true }
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
  await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, { tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
    pendingBuys: [{ symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: .5, ml_entry_price: 100, ml_stop_loss: null, ml_target1: null, ml_target2: null,
      reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null }] }))
  // First fill: one board lot of a 1,500-share target; the 500-share remainder continues until 13:20.
  const a = { schema: 'l4-entry-authorization-v1', id: `${id}:${review.checksum}:${day}:2327`, planId: id, review: review.checksum, tradeDate: day,
    symbol: '2327', requestedShares: 1500, maxPrice: 103, grossBudget: 154_500, expiresAtMs: at('09:50') }
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',1000,101,101000,?,'${day} 01:25:00')`)
    .run(JSON.stringify({ l4_plan_id: id, entry_authorization: a, paper_child_terminal: true, [L4_ENTRY_CONTINUATION_UNTIL_NOTE]: until }))
  // 3374's sale needs 151,500 of 2327: the 101,000 filled plus the 500-share odd-lot remainder prepared at 101.
  const plan = { ...base, execution_review: review, sealed_execution: { schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
    exit_rules: { '3374': { mode: 'selected_ready_or_filled', reason: 'synthetic_sealed_rotation', credits: [{ symbol: '2327', credit_start: 0, credit_end: 151_500 }] } } } }
  f.ports.nowMs = at('10:00')
  try {
    const checked = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, { plan, symbol: '3374', reduceShares: 30, nav: 4e6, cfg: f.cfg,
      positions: [{ symbol: '3374', shares: 30, entry_date: '2026-10-15' }, { symbol: '2327', shares: 1000, entry_date: day }],
      prices: new Map([['3374', 20], ['2327', 101]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 } as any }))).result
    assert.equal(checked.satisfied, true, JSON.stringify(checked))
    assert.equal(checked.evidence!['2327'].grossCredit, 101_000)
    assert.equal(checked.evidence!['2327'].preparedGross, 500 * 101)
    // Every executable read asked the proxy for the odd-lot stream book; the board-lot book was never read for this leg.
    assert.ok(reads.filter(r => r.startsWith('/orderbooks')).length >= 3, reads.join(','))
    assert.ok(reads.filter(r => r.startsWith('/orderbooks')).every(r => r.endsWith(':odd')), reads.join(','))
  } finally { f.close() }
})

type RotationLotScenario = {
  nav: number
  creditEnd: number
  requestedShares?: number
  filledShares?: number
  boardLot503?: boolean
  oddLot503?: boolean
  boardPrice?: number
  oddPrice?: number
  mislabeledOddLot?: boolean
}

async function runRotationLotScenario(opts: RotationLotScenario) {
  const f = l4NativeFixture(), day = '2026-10-16', at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'a'.repeat(64), until = at('13:20'), reads: string[] = []
  const boardPx = opts.boardPrice ?? 101, oddPx = opts.oddPrice ?? 101
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input), time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    reads.push(url.replace('https://fixture.invalid', '') + (odd ? ':odd' : ':board'))
    const monitoring = { symbol: '2327', last: boardPx, price: boardPx, open: 100, high: boardPx, low: 100, reference_price: 100, total_volume: 100000,
      bid: boardPx - 0.5, ask: boardPx, ts: time }
    if (odd && opts.oddLot503 && (url.endsWith('/orderbooks') || url.includes('/orderbook/'))) {
      return Response.json({ detail: { status: 'empty', count: 0, error_count: 1, data: {},
        errors: { '2327': { ...STALE_ODD_BOOK, symbol: '2327' } }, lot_type: 'odd_lot' } }, { status: 503 })
    }
    if (!odd && opts.boardLot503 && (url.endsWith('/orderbooks') || url.includes('/orderbook/'))) {
      return Response.json({ detail: { status: 'empty', count: 0, error_count: 1, data: {},
        errors: { '2327': { ...STALE_ODD_BOOK, symbol: '2327', lot_type: 'board_lot' } }, lot_type: 'board_lot' } }, { status: 503 })
    }
    const px = odd ? oddPx : boardPx
    const lotType = odd && !opts.mislabeledOddLot ? 'odd_lot' : 'board_lot'
    const book = { symbol: '2327', status: 'ok', source_time: time, received_at: time, confirmed_at: time, quote_age_ms: 0, source_age_ms: 0,
      lot_type: lotType, volume_unit: lotType === 'odd_lot' ? 'shares' : 'lots', last: px, price: px,
      bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5], ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
      bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000) }
    if (url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2327': monitoring } })
    if (url.endsWith('/orderbooks')) return Response.json({ data: { '2327': book } })
    if (url.includes('/orderbook/')) return Response.json({ data: book })
    if (url.includes('/snapshot/')) return Response.json({ data: monitoring })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    throw new Error('unseeded_native_source:' + url)
  }
  const base: any = { schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
    signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
    nav_at_decision: opts.nav, account_anchor: { order_watermark: 0, cash: opts.nav, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2327': .125 }, targets: { '2327': { weight: .125, current_weight: 0, locked: false, expected_return_gross: .03 } },
    constraints: { exposure_cap: .45, name_cap: .125, min_weight: .03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' } }
  const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)
  const open = at('09:00'), bars = [100, 100, 100, 101].flatMap((close, n) => Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })))
  const signal: any = { tradeDate: day, nowMs: at('09:20'), label: 'start', bars, benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
    quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true }
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
  await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, { tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
    pendingBuys: [{ symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: .5, ml_entry_price: 100, ml_stop_loss: null, ml_target1: null, ml_target2: null,
      reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null }] }))
  const filled = opts.filledShares ?? 0
  if (filled > 0 && opts.requestedShares) {
    const a = { schema: 'l4-entry-authorization-v1', id: `${id}:${review.checksum}:${day}:2327`, planId: id, review: review.checksum, tradeDate: day,
      symbol: '2327', requestedShares: opts.requestedShares, maxPrice: 103, grossBudget: opts.requestedShares * 103, expiresAtMs: at('09:50') }
    f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',?,101,?,?,'${day} 01:25:00')`)
      .run(filled, filled * 101, JSON.stringify({ l4_plan_id: id, entry_authorization: a, paper_child_terminal: true, [L4_ENTRY_CONTINUATION_UNTIL_NOTE]: until }))
  }
  const plan = { ...base, execution_review: review, sealed_execution: { schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
    exit_rules: { '3374': { mode: 'selected_ready_or_filled', reason: 'synthetic_sealed_rotation', credits: [{ symbol: '2327', credit_start: 0, credit_end: opts.creditEnd }] } } } }
  // Fresh entry (no continuation) checks inside the 30-min recovery window (09:30); continuation checks at 10:00.
  f.ports.nowMs = filled > 0 ? at('10:00') : at('09:30')
  try {
    const checked = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, { plan, symbol: '3374', reduceShares: 30, nav: opts.nav, cfg: f.cfg,
      positions: [{ symbol: '3374', shares: 30, entry_date: '2026-10-15' }, ...(filled > 0 ? [{ symbol: '2327', shares: filled, entry_date: day }] : [])],
      prices: new Map([['3374', 20], ['2327', boardPx]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 } as any }))).result
    return { checked, reads }
  } finally { f.close() }
}

test('CARD-240(b): board-lot continuation and fresh whole-lot legs still pass when odd-lot book returns 503; odd-lot remainder credit stays fail-closed', async () => {
  // PROBE-B: 3,000-share target with 1,000 filled -> 2,000-share board-lot remainder; odd-lot book is 503.
  const cont = await runRotationLotScenario({ nav: 4e6, requestedShares: 3000, filledShares: 1000, creditEnd: 303_000, oddLot503: true })
  assert.equal(cont.checked.satisfied, true, JSON.stringify(cont.checked))
  assert.equal(cont.checked.evidence!['2327'].grossCredit, 101_000)
  assert.equal(cont.checked.evidence!['2327'].preparedGross, 2000 * 101)
  assert.ok(cont.reads.filter(r => r.startsWith('/orderbooks')).every(r => r.endsWith(':board')), cont.reads.join(','))

  // Fresh replacement with ~1,856-share budget (nav 1.5M * 0.125 = 187.5k @ 101): credits ONLY the 1,000-share board-lot leg
  // when odd-lot book is 503, never the unexecutable 856-share odd-lot remainder.
  const wholeOnly = await runRotationLotScenario({ nav: 1.5e6, creditEnd: 101_000, oddLot503: true })
  assert.equal(wholeOnly.checked.satisfied, true, JSON.stringify(wholeOnly.checked))
  assert.equal(wholeOnly.checked.evidence!['2327'].preparedGross, 1000 * 101)
  const overCredited = await runRotationLotScenario({ nav: 1.5e6, creditEnd: 151_500, oddLot503: true })
  assert.equal(overCredited.checked.satisfied, false, 'odd-lot remainder must not be credited on a board-lot tick')
  assert.equal(overCredited.checked.evidence!['2327'].preparedGross, 1000 * 101)
})

test('CARD-240(b) + ROTGATE-ODDLOT-QUOTE: sub-1,000-share legs still fail closed when odd-lot book is 503 even with healthy board-lot book', async () => {
  // Continuation with 500-share odd-lot remainder: odd-lot 503 must fail closed and never touch board-lot book.
  const oddCont = await runRotationLotScenario({ nav: 4e6, requestedShares: 1500, filledShares: 1000, creditEnd: 151_500, oddLot503: true })
  assert.equal(oddCont.checked.satisfied, false, JSON.stringify(oddCont.checked))
  assert.equal(oddCont.checked.evidence!['2327'].preparedGross, 0)
  assert.ok(oddCont.reads.filter(r => r.startsWith('/orderbooks')).every(r => r.endsWith(':odd')), oddCont.reads.join(','))

  // Fresh replacement sized < 1,000 shares (nav 600k * 0.125 = 75k @ 101 = ~742 shares): odd-lot 503 must fail closed.
  const oddFresh = await runRotationLotScenario({ nav: 600_000, creditEnd: 50_000, oddLot503: true })
  assert.equal(oddFresh.checked.satisfied, false, JSON.stringify(oddFresh.checked))
  assert.equal(oddFresh.checked.evidence!['2327'].preparedGross, 0)
})

test('CARD-240(a): each leg uses its own authoritative lot-type quote cleanly with no cross-relabeling', async () => {
  // Board-lot leg is unaffected when odd-lot ask exceeds maxBuyPrice (104 > 103).
  const boardClean = await runRotationLotScenario({ nav: 4e6, requestedShares: 3000, filledShares: 1000, creditEnd: 303_000, boardPrice: 101, oddPrice: 104 })
  assert.equal(boardClean.checked.satisfied, true, JSON.stringify(boardClean.checked))
  assert.equal(boardClean.checked.evidence!['2327'].preparedGross, 2000 * 101)

  // Fresh sub-1,000-share leg: board-lot ask 100 (budget ~74,997 -> 749 shares), odd-lot ask 102 (<= 103):
  // re-sizes and prices strictly on odd-lot book (floor(budget / 102) * 102, never 749 * 100 or 749 * 102).
  const oddResized = await runRotationLotScenario({ nav: 600_000, creditEnd: 70_000, boardPrice: 100, oddPrice: 102 })
  assert.equal(oddResized.checked.satisfied, true, JSON.stringify(oddResized.checked))
  const oddGross = oddResized.checked.evidence!['2327'].preparedGross
  assert.equal(oddGross % 102, 0, `expected odd-lot fill at 102, got ${oddGross}`)
  assert.ok(oddGross >= 730 * 102 && oddGross <= 736 * 102, `expected ~735 shares @ 102, got ${oddGross}`)

  // Fresh sub-1,000-share leg where board-lot ask <= maxBuyPrice (101 <= 103) but odd-lot ask > maxBuyPrice (104 > 103): fail closed.
  const oddTooHigh = await runRotationLotScenario({ nav: 600_000, creditEnd: 50_000, boardPrice: 101, oddPrice: 104 })
  assert.equal(oddTooHigh.checked.satisfied, false, JSON.stringify(oddTooHigh.checked))
  assert.equal(oddTooHigh.checked.evidence!['2327'].preparedGross, 0)

  // Mislabeled lot_type ('board_lot' returned for an odd_lot request) is rejected.
  const mislabeled = await runRotationLotScenario({ nav: 600_000, creditEnd: 50_000, mislabeledOddLot: true })
  assert.equal(mislabeled.checked.satisfied, false, JSON.stringify(mislabeled.checked))
  assert.equal(mislabeled.checked.evidence!['2327'].preparedGross, 0)
})

test('CARD-240(a)/(b): board-lot 503 with healthy odd-lot book passes genuine odd-lot legs and fails closed for >= 1,000-share targets', async () => {
  // >= 1,000-share target with board-lot 503 must NOT fall back to odd-lot book.
  const wholeBlocked = await runRotationLotScenario({ nav: 2e6, creditEnd: 100_000, boardLot503: true })
  assert.equal(wholeBlocked.checked.satisfied, false, JSON.stringify(wholeBlocked.checked))
  assert.equal(wholeBlocked.checked.evidence!['2327'].preparedGross, 0)

  // Genuine < 1,000-share target (nav 600k * 0.125 = 75k @ 101 -> ~742 shares) with board-lot 503 still passes on odd-lot book.
  const oddFallback = await runRotationLotScenario({ nav: 600_000, creditEnd: 70_000, boardLot503: true, oddPrice: 101 })
  assert.equal(oddFallback.checked.satisfied, true, JSON.stringify(oddFallback.checked))
  assert.ok(oddFallback.checked.evidence!['2327'].preparedGross >= 70_000, JSON.stringify(oddFallback.checked))
})

test('#710 T1 exit wiring (mB): pollIntradayStopLoss passes KV l5OddLot=5000 to exit sell fill (blocks 7000ms odd-lot symbol_event; default 10000ms fills)', async () => {
  const runExit = async (executionQuoteMaxAgeMs?: { book: number; l5Board: number; l5OddLot: number; signal: number }) => {
    const f = l4NativeFixture()
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.ports.nowMs = Date.parse('2026-09-14T10:50:00+08:00')
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    if (executionQuoteMaxAgeMs) {
      f.cfg.position.executionQuoteMaxAgeMs = executionQuoteMaxAgeMs
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
    }
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const odd = String(init?.body ?? '').includes('odd_lot') || url.includes('lot_type=odd_lot')
      const srcIso = new Date(f.ports.nowMs - 7_000).toISOString()
      const recvIso = new Date(f.ports.nowMs - 100).toISOString()
      const quote = {
        symbol: '2206', status: 'ok',
        confirmation_mode: 'symbol_event', session_epoch: 1,
        source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
        quote_age_ms: 100, source_age_ms: 7_000,
        lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
        last: 38, price: 38, open: 38, high: 38.5, low: 37.5, reference_price: 38, total_volume: 1000,
        bid: 37.95, ask: 38,
        bid_prices: [37.95, 37.9, 37.85, 37.8, 37.75], ask_prices: [38, 38.05, 38.1, 38.15, 38.2],
        bid_volumes: [1000, 1000, 1000, 1000, 1000], ask_volumes: [1000, 1000, 1000, 1000, 1000],
      }
      if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2206': quote } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
      return new Response('not seeded', { status: 404 })
    }
    f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) VALUES(1,'2206','odd holding',938,50,50,'2026-09-11',45)")
    const risk: any = { halt: false, forceLiquidate: false, maxPositionPct: .25, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 }
    try {
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))
      const sells = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='2206' AND side='sell'").all() as any[]
      const remaining = (f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2206'").get() as any)?.shares ?? 0
      return { sells, remaining }
    } finally { f.close() }
  }

  const tight = await runExit({ book: 1500, l5Board: 3000, l5OddLot: 5000, signal: 90_000 })
  assert.equal(tight.sells.length, 0, 'KV l5OddLot=5000 must reject 7000ms odd-lot symbol_event exit fill')
  assert.equal(tight.remaining, 938)

  const baseline = await runExit()
  assert.equal(baseline.sells.length, 1, 'default l5OddLot=10000 must fill 7000ms odd-lot symbol_event exit')
  assert.equal(baseline.sells[0].shares, 938)
  assert.equal(baseline.remaining, 0)
})

test('#710 F2 board-lot exit wiring (xG): pollIntradayStopLoss passes KV l5Board=1500 to board-lot exit sell fill (blocks 2500ms symbol_event; default 3000ms fills)', async () => {
  const runBoardExit = async (executionQuoteMaxAgeMs?: { book: number; l5Board: number; l5OddLot: number; signal: number }) => {
    const f = l4NativeFixture()
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.ports.nowMs = Date.parse('2026-09-14T10:50:00+08:00')
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    if (executionQuoteMaxAgeMs) {
      f.cfg.position.executionQuoteMaxAgeMs = executionQuoteMaxAgeMs
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
    }
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const odd = String(init?.body ?? '').includes('odd_lot') || url.includes('lot_type=odd_lot')
      const srcIso = new Date(f.ports.nowMs - 2_500).toISOString()
      const recvIso = new Date(f.ports.nowMs - 100).toISOString()
      const quote = {
        symbol: '2206', status: 'ok',
        confirmation_mode: 'symbol_event', session_epoch: 1,
        source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
        quote_age_ms: 100, source_age_ms: 2_500,
        lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
        last: 38, price: 38, open: 38, high: 38.5, low: 37.5, reference_price: 38, total_volume: 1000,
        bid: 37.95, ask: 38,
        bid_prices: [37.95, 37.9, 37.85, 37.8, 37.75], ask_prices: [38, 38.05, 38.1, 38.15, 38.2],
        bid_volumes: [10, 10, 10, 10, 10], ask_volumes: [10, 10, 10, 10, 10],
      }
      if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2206': quote } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
      return new Response('not seeded', { status: 404 })
    }
    f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) VALUES(1,'2206','board holding',1000,50,50,'2026-09-11',45)")
    const risk: any = { halt: false, forceLiquidate: false, maxPositionPct: .25, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 }
    try {
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))
      const sells = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='2206' AND side='sell'").all() as any[]
      const remaining = (f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2206'").get() as any)?.shares ?? 0
      return { sells, remaining }
    } finally { f.close() }
  }

  const tight = await runBoardExit({ book: 1500, l5Board: 1500, l5OddLot: 10000, signal: 90_000 })
  assert.equal(tight.sells.length, 0, 'KV l5Board=1500 must reject 2500ms board-lot symbol_event exit fill')
  assert.equal(tight.remaining, 1000)

  const baseline = await runBoardExit()
  assert.equal(baseline.sells.length, 1, 'default l5Board=3000 must fill 2500ms board-lot symbol_event exit')
  assert.equal(baseline.sells[0].shares, 1000)
  assert.equal(baseline.remaining, 0)
})
