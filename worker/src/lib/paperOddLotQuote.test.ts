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
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, 0))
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

test('ODDLOT-FOLLOWUP-RISKS #240(b): odd-lot 503 falls back to board-lot for whole-lot legs while keeping odd-lot legs fail-closed', async () => {
  const day = '2026-10-16'
  const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'b'.repeat(64)
  const until = at('13:20')

  type Scenario = {
    oddLotMode: 'all_503' | 'exec_503_only' | 'both_503'
    targets: Array<{ symbol: string; sector: string; weight: number; creditEnd: number; heldFirstFill?: { requestedShares: number; filledShares: number } }>
    nav?: number
    clock?: string
  }

  async function runScenario(sc: Scenario) {
    const f = l4NativeFixture()
    const reads: string[] = []
    let oddOrderbookCalls = 0
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))

    for (const t of sc.targets) {
      f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks(symbol, name, sector) VALUES(?, ?, ?)`).run(t.symbol, t.symbol, t.sector)
    }

    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const time = new Date(f.ports.nowMs).toISOString()
      const bodyStr = String(init?.body ?? '')
      const odd = url.includes('lot_type=odd_lot') || bodyStr.includes('odd_lot')
      let symbols: string[] = []
      try {
        const parsed = bodyStr ? JSON.parse(bodyStr) : null
        if (Array.isArray(parsed?.symbols)) symbols = parsed.symbols
      } catch { /* ignore */ }
      if (symbols.length === 0) {
        const m = url.match(/\/(?:orderbook|snapshot)\/([^/?]+)/)
        if (m) symbols = [m[1]]
      }
      reads.push(`${url.replace('https://fixture.invalid', '')}[${symbols.join(',')}]:${odd ? 'odd' : 'board'}`)

      if (url.endsWith('/orderbooks')) {
        if (odd) oddOrderbookCalls += 1
        const failOdd = odd && (sc.oddLotMode === 'all_503' || sc.oddLotMode === 'both_503' || (sc.oddLotMode === 'exec_503_only' && oddOrderbookCalls >= 2))
        const failBoard = !odd && sc.oddLotMode === 'both_503'
        if (failOdd || failBoard) {
          const errors: Record<string, unknown> = {}
          for (const s of symbols) errors[s] = { ...STALE_ODD_BOOK, symbol: s, lot_type: odd ? 'odd_lot' : 'board_lot' }
          return Response.json({ detail: { status: 'orderbook_unavailable', lot_type: odd ? 'odd_lot' : 'board_lot', errors } }, { status: 503 })
        }
        const data: Record<string, unknown> = {}
        for (const s of symbols) {
          data[s] = {
            symbol: s, status: 'ok', source_time: time, received_at: time, confirmed_at: time, quote_age_ms: 0, source_age_ms: 0,
            lot_type: odd ? 'odd_lot' : 'board_lot', last: 101, price: 101,
            bid_prices: [100.5, 100, 99.9, 99.8, 99.7], ask_prices: [101, 101.5, 102, 102.5, 103],
            bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
          }
        }
        return Response.json({ data })
      }
      if (url.endsWith('/snapshots') || url.endsWith('/quotes')) {
        const data: Record<string, unknown> = {}
        for (const s of symbols) {
          data[s] = { symbol: s, last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100000, bid: 100.5, ask: 101, ts: time }
        }
        return Response.json({ data })
      }
      if (url.includes('/snapshot/')) {
        const s = symbols[0] ?? '2327'
        return Response.json({ data: { symbol: s, last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100000, bid: 100.5, ask: 101, ts: time } })
      }
      if (url.includes('trend')) return Response.json({ slope_5min: .002 })
      throw new Error('unseeded_native_source:' + url)
    }

    const weights: Record<string, number> = {}
    const targetsMap: Record<string, any> = {}
    for (const t of sc.targets) {
      weights[t.symbol] = t.weight
      targetsMap[t.symbol] = { weight: t.weight, current_weight: 0, locked: false, expected_return_gross: .03 }
    }
    const base: any = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
      signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
      nav_at_decision: 1e6, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights, targets: targetsMap,
      constraints: { exposure_cap: .45, name_cap: .125, min_weight: .03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: sc.targets.length, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
    await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)

    const open = at('09:00')
    const bars = [100, 100, 100, 101].flatMap((close, n) => Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })))
    const signal: any = {
      tradeDate: day, nowMs: at('09:20'), label: 'start', bars, benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
      benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
      quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    }
    const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, 0))
    for (const t of sc.targets) {
      await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, t.symbol, saved))
    }
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
      pendingBuys: sc.targets.map(t => ({
        symbol: t.symbol, name: 'fixture', signal: 'HOLD', confidence: .5, ml_entry_price: 100, ml_stop_loss: null, ml_target1: null, ml_target2: null,
        reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
      })),
    }))

    const positions: any[] = [{ symbol: '3374', shares: 30, entry_date: '2026-10-15' }]
    const prices = new Map<string, number>([['3374', 20]])
    for (const t of sc.targets) {
      prices.set(t.symbol, 101)
      if (t.heldFirstFill) {
        const a = {
          schema: 'l4-entry-authorization-v1', id: `${id}:${review.checksum}:${day}:${t.symbol}`, planId: id, review: review.checksum, tradeDate: day,
          symbol: t.symbol, requestedShares: t.heldFirstFill.requestedShares, maxPrice: 103, grossBudget: t.heldFirstFill.requestedShares * 103, expiresAtMs: at('09:50'),
        }
        f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'buy',?,101,?,?,'${day} 01:25:00')`)
          .run(t.symbol, t.heldFirstFill.filledShares, t.heldFirstFill.filledShares * 101,
            JSON.stringify({ l4_plan_id: id, entry_authorization: a, paper_child_terminal: true, [L4_ENTRY_CONTINUATION_UNTIL_NOTE]: until }))
        positions.push({ symbol: t.symbol, shares: t.heldFirstFill.filledShares, entry_date: day })
      }
    }

    const plan = {
      ...base, execution_review: review,
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
        exit_rules: {
          '3374': {
            mode: 'selected_ready_or_filled', reason: 'synthetic_sealed_rotation',
            credits: sc.targets.map(t => ({ symbol: t.symbol, credit_start: 0, credit_end: t.creditEnd })),
          },
        },
      },
    }
    f.ports.nowMs = at(sc.clock ?? '10:00')
    try {
      const checked = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '3374', reduceShares: 30, nav: sc.nav ?? 4e6, cfg: f.cfg, positions, prices,
        risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8 } as any,
      }))).result
      return { checked, reads }
    } finally { f.close() }
  }

  // Case 1: odd-lot 503 on BOTH signal and execution reads, healthy board-lot, 2,000-share whole-lot continuation -> PASSES!
  const c1 = await runScenario({
    oddLotMode: 'all_503',
    targets: [{ symbol: '2327', sector: 'Electronic', weight: .125, creditEnd: 301_000, heldFirstFill: { requestedShares: 3000, filledShares: 1000 } }],
  })
  assert.equal(c1.checked.satisfied, true, JSON.stringify(c1.checked))
  assert.equal(c1.checked.evidence!['2327'].grossCredit, 101_000)
  assert.equal(c1.checked.evidence!['2327'].preparedGross, 2000 * 101)
  assert.ok(c1.reads.some(r => r === '/orderbooks[2327]:odd'), c1.reads.join(','))
  assert.ok(c1.reads.some(r => r === '/orderbooks[2327]:board'), c1.reads.join(','))

  // Case 1b: whole-lot FIRST ENTRY (09:30, no continuation) when odd-lot is 503 -> falls back to board-lot and PASSES!
  const c1b = await runScenario({
    oddLotMode: 'all_503',
    clock: '09:30',
    nav: 4e6,
    targets: [{ symbol: '2327', sector: 'Electronic', weight: .125, creditEnd: 300_000 }],
  })
  assert.equal(c1b.checked.satisfied, true, JSON.stringify(c1b.checked))
  assert.equal(c1b.checked.evidence!['2327'].preparedGross, 4000 * 101)

  // Case 2: odd-lot signal read succeeds (200), odd-lot execution read returns 503 -> falls back to board-lot and PASSES!
  const c2 = await runScenario({
    oddLotMode: 'exec_503_only',
    targets: [{ symbol: '2327', sector: 'Electronic', weight: .125, creditEnd: 301_000, heldFirstFill: { requestedShares: 3000, filledShares: 1000 } }],
  })
  assert.equal(c2.checked.satisfied, true, JSON.stringify(c2.checked))
  assert.equal(c2.checked.evidence!['2327'].preparedGross, 2000 * 101)

  // Case 3a: sub-1,000 continuation (500 remaining shares) when odd-lot is 503 -> stays FAIL-CLOSED and never reads board-lot!
  const c3a = await runScenario({
    oddLotMode: 'all_503',
    targets: [{ symbol: '2327', sector: 'Electronic', weight: .125, creditEnd: 151_500, heldFirstFill: { requestedShares: 1500, filledShares: 1000 } }],
  })
  assert.equal(c3a.checked.satisfied, false, JSON.stringify(c3a.checked))
  assert.equal(c3a.checked.evidence!['2327'].preparedGross, 0)
  assert.equal(c3a.reads.filter(r => r.startsWith('/orderbooks') && r.endsWith(':board')).length, 0, c3a.reads.join(','))

  // Case 3b: sub-1,000 FIRST ENTRY at 09:30 (within entry window; budget = 50,000 -> 495 shares < 1,000) when odd-lot is 503:
  // short-circuits immediately on `bookLotType !== 'odd_lot'` -> FAIL-CLOSED (0 preparedGross, never runs downstream odd-lot book check)!
  const c3b = await runScenario({
    oddLotMode: 'all_503',
    clock: '09:30',
    nav: 1e6,
    targets: [{ symbol: '2327', sector: 'Electronic', weight: .05, creditEnd: 40_000 }],
  })
  assert.equal(c3b.checked.satisfied, false, JSON.stringify(c3b.checked))
  assert.equal(c3b.checked.evidence!['2327'].preparedGross, 0)
  assert.equal(c3b.reads.filter(r => r === '/orderbooks[2327]:odd').length, 1, `should stop before downstream odd-lot execution reads: ${c3b.reads.join(',')}`)

  // Case 4: Mixed same-round replacements (board-lot 2327 + odd-lot 2330) when odd-lot is 503:
  // whole-lot leg 2327 is prepared on board-lot (not skipped!), while odd-lot leg 2330 stays fail-closed (0).
  const c4 = await runScenario({
    oddLotMode: 'all_503',
    targets: [
      { symbol: '2327', sector: 'Electronic', weight: .125, creditEnd: 301_000, heldFirstFill: { requestedShares: 3000, filledShares: 1000 } },
      { symbol: '2330', sector: 'Semiconductor', weight: .125, creditEnd: 151_500, heldFirstFill: { requestedShares: 1500, filledShares: 1000 } },
    ],
  })
  assert.equal(c4.checked.evidence!['2327'].preparedGross, 2000 * 101)
  assert.equal(c4.checked.evidence!['2330'].preparedGross, 0)
  assert.equal(c4.checked.satisfied, false, 'overall gate still requires both credits, but 2327 board-lot leg contributes real coverage')
  assert.ok(c4.checked.coverage > 0.8 && c4.checked.coverage < 1, `expected partial coverage from 2327+filled 2330, got ${c4.checked.coverage}`)

  // Case 5: Both odd-lot and board-lot return 503 -> FAIL-CLOSED!
  const c5 = await runScenario({
    oddLotMode: 'both_503',
    targets: [{ symbol: '2327', sector: 'Electronic', weight: .125, creditEnd: 301_000, heldFirstFill: { requestedShares: 3000, filledShares: 1000 } }],
  })
  assert.equal(c5.checked.satisfied, false, JSON.stringify(c5.checked))
  assert.equal(c5.checked.evidence!['2327'].preparedGross, 0)
})
