// NEW-1030-12: behaviour tests for three entry wirings that were only pinned as source strings:
// the AUD-5 lot relock, the R14 late authorization of a latched second breakout, and the
// intraday_nav_marks_missing buy block. Each runs the real runIntradayCheck over the native fixture.
import assert from 'node:assert/strict'
import test from 'node:test'
import fs from 'node:fs'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { hmmLineage } from './hmmLifecycle'
import { finalizeSinglePlan } from './premarketSinglePlan'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { runIntradayCheck } from './paperEntryTasks'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
// The allocator adapter plans from the frozen v1 source policy, then migrates it to v2.
const V1_SOURCE_CONSTRAINTS={exposure_cap:.8,name_cap:.08,min_weight:.03,max_positions:5}
import { buildMarketRegimeState } from './marketRegimeState'
import { captureL4AccountContext } from './l4AccountContext'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { withPaperExecutionScope } from './paperExecutionScope'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { readSecondBreakout } from './paperSecondBreakoutState'
import { SECOND_BREAKOUT_POLICY } from './paperSecondBreakout'
import {
  executionQuoteMaxAgeMs,
  l4EntryDeadlineMs,
  type ExecutionQuoteMaxAgeMs,
  type L5MinDepthLevels,
} from './tradingConfig'
import { P7_ARTIFACT_A, seedP7Streak } from './p7R33Fixture.testSupport'

const skip = process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs an interpreter with ml-controller deps'
type Options = {
  signalDate?: string; tradeDate?: string; cash?: number
  boardAsk?: number; oddAsk?: number; oddBookDown?: boolean; oddBookStaleMs?: number
  oddBookSymbolEventSourceAgeMs?: number; oddBookDepthLevels?: number
  boardBookSymbolEventSourceAgeMs?: number; boardBookDepthLevels?: number
  executionQuoteMaxAgeMs?: ExecutionQuoteMaxAgeMs; l5MinDepthLevels?: L5MinDepthLevels
  // OR15 owner: the last trade price, and a minute ('HH:MM') whose bar re-crosses the opening range, after a dip in the minute before;
  // the opening range then reaches down to 19, so the structural stop leaves a net reward-risk the OR15 plan accepts.
  last?: number; recrossAt?: string
  held?: { symbol: string; shares: number; previousClose: number | null }
  marketLevel?: { level: 'red' | 'black'; score: number }
  // Proxy Tick subscription time ('HH:MM', default 08:55); read per fetch, so a test may change it between rounds.
  subscribedAt?: string
  // P5: three losing stops booked on the signal date, before the account capture.
  p5Stops?: boolean
  // P7: five disjoint matured R33 cohorts whose Ê>cost picks trail the pool mean.
  p7Streak?: boolean
  // trading:config position.minPositionValue, set after `cash` (which lowers it to 1000).
  minPositionValue?: number
  // #729 D5 wiring: omit the first N opening minutes of 2330 with valid stream continuity proof (delayed open).
  delayedOpenLeadMinutes?: number
}

async function nativeEntry(opts: Options = {}) {
  const S = opts.signalDate ?? '2026-09-11', T = opts.tradeDate ?? '2026-09-14'
  const f = l4NativeFixture()
  f.ports.nowMs = Date.parse(T + 'T00:00:00Z')
  f.sqls.ops.prepare("INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')")
    .run(S, 'fixture-' + S, T, 'fixture-' + T)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
  let heldReads = 0
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['2330'], lot_type: 'odd_lot' })
    const quote: any = { symbol: '2330', status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
      last: 20, price: 20, open: 20, high: 20.5, low: 19.5, reference_price: 20, total_volume: 100000,
      bid: 19.95, ask: 20, bid_prices: [19.95, 19.9, 19.85, 19.8, 19.75], ask_prices: [20, 20.05, 20.1, 20.15, 20.2],
      bid_volume: 10, ask_volume: 1, bid_volumes: [10, 10, 10, 10, 10], ask_volumes: [1, 1, 1, 1, 1] }
    if (opts.last != null) Object.assign(quote, { last: opts.last, price: opts.last, high: Math.max(20.5, opts.last), bid: opts.last - .05,
      bid_prices: [1, 2, 3, 4, 5].map(i => Math.round((opts.last! - i * .05) * 100) / 100) })
    // The board book passes L5 quality, so no odd-lot book is read before sizing.
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    if (!odd && opts.boardAsk != null) Object.assign(quote, { ask: opts.boardAsk,
      ask_prices: [0, 1, 2, 3, 4].map(i => Math.round((opts.boardAsk! + i * .05) * 100) / 100) })
    if (!odd && url.includes('orderbook') && opts.boardBookSymbolEventSourceAgeMs != null) {
      const srcIso = new Date(f.ports.nowMs - opts.boardBookSymbolEventSourceAgeMs).toISOString()
      const recvIso = new Date(f.ports.nowMs - 100).toISOString()
      Object.assign(quote, {
        confirmation_mode: 'symbol_event',
        session_epoch: 1,
        source_time: srcIso,
        received_at: recvIso,
        confirmed_at: recvIso,
        quote_age_ms: 100,
        source_age_ms: opts.boardBookSymbolEventSourceAgeMs,
      })
    }
    if (!odd && opts.boardBookDepthLevels != null) {
      const k = opts.boardBookDepthLevels
      Object.assign(quote, {
        bid_prices: quote.bid_prices.slice(0, k),
        ask_prices: quote.ask_prices.slice(0, k),
        bid_volumes: quote.bid_volumes.slice(0, k),
        ask_volumes: quote.ask_volumes.slice(0, k),
      })
    }
    if (odd) {
      if (opts.oddBookDown && url.includes('orderbook')) return new Response('odd lot unavailable', { status: 503 })
      Object.assign(quote, { lot_type: 'odd_lot', volume_unit: 'shares', bid_volume: 10000, ask_volume: 31,
        bid_volumes: [10000, 10000, 10000, 10000, 10000], ask_volumes: [31, 0, 0, 0, 0] })
      if (opts.oddBookStaleMs != null) {
        const staleIso = new Date(f.ports.nowMs - opts.oddBookStaleMs).toISOString()
        Object.assign(quote, { source_time: staleIso, received_at: staleIso, confirmed_at: staleIso,
          quote_age_ms: opts.oddBookStaleMs, source_age_ms: opts.oddBookStaleMs })
      }
      if (opts.oddBookSymbolEventSourceAgeMs != null) {
        const srcIso = new Date(f.ports.nowMs - opts.oddBookSymbolEventSourceAgeMs).toISOString()
        const recvIso = new Date(f.ports.nowMs - 100).toISOString()
        Object.assign(quote, {
          confirmation_mode: 'symbol_event',
          session_epoch: 1,
          source_time: srcIso,
          received_at: recvIso,
          confirmed_at: recvIso,
          quote_age_ms: 100,
          source_age_ms: opts.oddBookSymbolEventSourceAgeMs,
        })
      }
      if (opts.oddAsk != null) Object.assign(quote, { ask: opts.oddAsk, bid: opts.oddAsk - .05,
        ask_prices: [0, 1, 2, 3, 4].map(i => Math.round((opts.oddAsk! + i * .05) * 100) / 100),
        bid_prices: [1, 2, 3, 4, 5].map(i => Math.round((opts.oddAsk! - i * .05) * 100) / 100) })
      if (opts.oddBookDepthLevels != null) {
        const n = opts.oddBookDepthLevels
        Object.assign(quote, {
          bid_prices: quote.bid_prices.slice(0, n),
          ask_prices: quote.ask_prices.slice(0, n),
          bid_volumes: quote.bid_volumes.slice(0, n),
          ask_volumes: quote.ask_volumes.slice(0, n),
        })
      }
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
      const data: Record<string, any> = { '2330': quote }
      // The holding is quoted once (the exit poll's read) and is gone when the NAV is marked.
      if (opts.held && String(init?.body ?? url).includes(opts.held.symbol) && ++heldReads === 1)
        data[opts.held.symbol] = { ...quote, symbol: opts.held.symbol, last: 10, price: 10, open: 10, high: 10, low: 10, reference_price: 10,
          bid: 10, ask: 10.05, bid_prices: [10, 9.99, 9.98, 9.97, 9.96], ask_prices: [10.05, 10.1, 10.15, 10.2, 10.25] }
      return Response.json({ data })
    }
    if (url.includes('/orderbook/')) return Response.json({ data: quote })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    if (url.includes('/snapshot/')) return Response.json({ data: quote })
    if (url.includes('/l5-market-data'))
      return Response.json({ status: 'ok', quotes: { '2330': { ...quote, provider: 'shioaji_proxy_orderbook', ask_volumes: [1, 1, 1, 1, 1] } } })
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
    if ((url.includes('tpex.org.tw') || url.includes('/tpex/openapi/'))) return Response.json([])
    if (url.includes('/kbars/')) {
      const px = url.includes('/0050') ? 100 : 20
      const open = Date.parse(T + 'T09:00:00+08:00')
      const recross = opts.recrossAt ? (Date.parse(`${T}T${opts.recrossAt}:00+08:00`) - open) / 60000 : null
      const close = (i: number) => px + (px === 20 ? (i === (recross ?? 0) - 1 ? -.01 : i >= 20 ? .1 : i >= 15 ? -.01 : 0) : 0)
      const leadSkip = px === 20 ? (opts.delayedOpenLeadMinutes ?? 0) : 0
      const subscribedAt = `${T}T${opts.subscribedAt ?? '08:55'}:00.000+08:00`
      const rows = Array.from({ length: recross != null && px === 20 ? recross + 1 : 25 }, (_, i) => ({
        i,
        ts: new Date(open + i * 60000).toISOString(),
        open: close(i),
        high: leadSkip > 0 && i === 5 ? 20.4 : close(i),
        low: recross != null && px === 20 && i < 15 ? 19 : (leadSkip > 0 && i === leadSkip ? 19.6 : close(i)),
        close: close(i),
        volume: 100,
        ...(leadSkip > 0 ? { session_epoch: 1 } : {}),
      })).filter(r => r.i >= leadSkip).map(({ i: _i, ...r }) => r)
      const tickContinuity = leadSkip > 0 ? {
        subscribed_at: subscribedAt, subscription_epoch: 1, subscription_generation: 'p1:1:1',
        session_epoch: 1, process_instance: 'p1', stream_live: true,
        last_tick_total_volume: rows.reduce((s, r) => s + r.volume, 0),
        last_tick_ts: `${T}T09:24:50+08:00`, last_tick_epoch: 1,
        last_callback_at: `${T}T09:24:50.000+08:00`, last_callback_epoch: 1,
        pending_volume: 0, pending_bars: 0, truncated_bars: 0,
        snapshot_at: `${T}T09:25:00.000+08:00`, completed_before: `${T}T09:25:00+08:00`, restored: null,
      } : undefined
      return Response.json({ status: 'ok', source: 'streaming_tick_accumulator', completed_only: true, subscribed_at: subscribedAt,
        ...(tickContinuity ? { tick_continuity: tickContinuity } : {}), data: rows })
    }
    if (url.includes('taifex')) return new Response('', { status: 503 })
    throw new Error('unseeded_native_source:' + url)
  }
  if (opts.cash != null) {
    f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?,initial_cash=? WHERE id=1').run(opts.cash, opts.cash)
    f.cfg.position.minPositionValue = 1000
  }
  if (opts.minPositionValue != null) f.cfg.position.minPositionValue = opts.minPositionValue
  if (opts.executionQuoteMaxAgeMs != null) f.cfg.position.executionQuoteMaxAgeMs = opts.executionQuoteMaxAgeMs
  if (opts.l5MinDepthLevels != null) f.cfg.position.l5MinDepthLevels = opts.l5MinDepthLevels
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, recent_accuracy_30d: .6,
    computed_at: S + 'T14:40:00+08:00', provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false } }))
  const dates: string[] = []
  for (let ms = Date.parse(S + 'T00:00:00Z'); dates.length < 60; ms -= 86400000)
    if (![0, 6].includes(new Date(ms).getUTCDay())) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),(?,30000,10,'green')").run(S, dates.at(-2)!)
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(S)
  f.sqls.market.prepare("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',?,?,'[]','{}','{}','{}','{}','{}',?)")
    .run(S, opts.marketLevel?.score ?? 10, opts.marketLevel?.level ?? 'green', S + 'T14:00:00Z')
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: S, computedAt: S + 'T14:00:00Z' })))
  f.seedRiskQuality(S)
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  // P7 reads only an R33 population (FG-11c): its case publishes an r33-roster pointer.
  const l3 = { artifact_id: opts.p7Streak ? P7_ARTIFACT_A : 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
  if (opts.p7Streak) seedP7Streak(f.sqls.learning, -0.01, l3.artifact_id)
  useV2PrivatePolicy(f.cfg,{ schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 })
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE'),(2,'0050','benchmark','TWSE')")
  for (const d of dates) f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(2,?,?)').run(d, d === dates.at(-1) ? 100 : 98)
  f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,?,20,20.5,19.5,20,20,1000000)').run(S)
  if (opts.p5Stops) {
    for (const [i, t] of (['02:00:00', '03:00:00', '04:00:00'] as const).entries())
      f.sqls.paper.prepare("INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'sell',1,20,20,?,?)")
        .run(`999${i}`, JSON.stringify({ realized_pnl: -100, exit_category: 'hard_stop', entry_date: '2026-08-20' }), `${S} ${t}`)
    // An account with order history has its previous-session close (P8 fails closed without it).
    const cash = opts.cash ?? 1_000_000
    f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(S, cash, cash)
  }
  const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, S))).result
  assert.equal(account.risk_limits.buys_halted, false)
  f.sqls.core.prepare(`INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
    VALUES(1,'2330','fixture',?,1,50,'synthetic fixture','HOLD',.5,0,1,1,?)`)
    .run(S, JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: false, hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)) }))
  const script = fileURLToPath(new URL('../../../ml-controller/tests/l4_native_chain_allocator.py', import.meta.url))
  const allocated = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', script], { input: JSON.stringify({ account, identity: l3,
    hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)), reward_ledger: [],
    constraints: { ...V1_SOURCE_CONSTRAINTS, buy_cost: .001425, sell_cost: .004425, name_cap: .08 } }), encoding: 'utf8' })
  assert.equal(allocated.status, 0, allocated.stderr)
  const parsed = JSON.parse(allocated.stdout.split('\n').find(line => line.startsWith('{"policy"'))!)
  f.cfg.l4Distribution = parsed.policy
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  const plan = parsed.envelope.plan
  await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, parsed.envelope))
  await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
  const pending = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, T, { allowFallbackRecent: false }))).result.pendingBuys
  assert.deepEqual(pending.map(p => p.symbol), ['2330'])
  await withPaperExecutionScope(f.ports, async () => {
    assert.equal((await finalizeSinglePlan(f.env, T, { plan_id: plan.plan_id, signal_date: S, context_hash: 'f'.repeat(64) })).ready, true)
  })
  if (opts.held) {
    // A holding the sealed plan never saw: booked into the account after the seal (the account capture and the
    // allocator need marks and risk history for every holding, so it cannot exist before). It is quoted only
    // on its first read (the exit poll), so the NAV valuation finds no live quote for it.
    f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market) VALUES(3,?,'held','TWSE')").run(opts.held.symbol)
    if (opts.held.previousClose != null)
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,?,?,?,?,?,1000000)')
        .run(S, opts.held.previousClose, opts.held.previousClose, opts.held.previousClose, opts.held.previousClose, opts.held.previousClose)
    f.sqls.paper.prepare("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date) VALUES(1,?,'held',?,10,10,?)")
      .run(opts.held.symbol, opts.held.shares, T)
  }
  const at = (clock: string) => { f.ports.nowMs = Date.parse(`${T}T${clock}+08:00`) }
  const run = () => withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
  const rows = (query: string, ...args: any[]) => f.sqls.paper.prepare(query).all(...args) as any[]
  const buys = () => rows("SELECT symbol,shares,price,note FROM paper_orders WHERE side='buy' ORDER BY id")
  const events = (symbol = '2330') => rows('SELECT event_type,status,reason,detail_json,source FROM paper_execution_events WHERE symbol=? ORDER BY id', symbol)
  return { f, T, S, plan, pending: pending[0], at, run, buys, events }
}

// 250,000 NAV x 8% name cap = 20,000: one board lot at the 20 entry price, so the board book is checked.
// The board ask of 20.05 then sizes the order to an odd lot (20,000 < 20,050), which must relock. The odd-lot
// book asks 19.95, so a fill kept from the board book is visible.
const RELOCK = { cash: 250_000, boardAsk: 20.05, oddAsk: 19.95 }

test('AUD-5 relock: a board-lot check sized to an odd lot is priced and filled on the odd-lot book', { skip }, async () => {
  const x = await nativeEntry(RELOCK)
  try {
    x.at('09:25:00')
    await x.run()
    const [buy, ...rest] = x.buys()
    assert.ok(buy, JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.equal(rest.length, 0)
    // Filled on the odd-lot book's 19.95 ask, and the relock prices the order at that book's one-tick-slipped
    // 20.00 rather than the board book's 20.05. Shares stay at the 997 already authorized at the board price:
    // the 20.05 limit caps any relocked fill at or below the board fill, so the relocked size never shrinks here.
    assert.equal(buy.price, 19.95)
    assert.equal(buy.shares, 31, 'odd-lot top-of-book volume')
    // The order records the relocked book's quote, not the board book it was first checked on.
    const note = JSON.parse(buy.note)
    assert.equal(note.quote_ask, 19.95)
    assert.equal(note.quote_ask_volume, 31)
    const relocked = x.events().filter(e => e.status === 'entry_lot_relocked')
    assert.equal(relocked.length, 1, JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.equal(relocked[0].reason, 'lot_type=odd_lot')
    assert.match(relocked[0].detail_json, /^\{"detail":"fill=20;shares=997"\}$/)
  } finally { x.f.close() }
})

test('AUD-5 relock counter: an unavailable odd-lot book blocks the entry, never a board-lot fill', { skip }, async () => {
  const x = await nativeEntry({ ...RELOCK, oddBookDown: true })
  try {
    x.at('09:25:00')
    await x.run()
    assert.deepEqual(x.buys(), [])
    assert.ok(!x.events().some(e => e.status === 'entry_lot_relocked'))
    const blocked = x.events().filter(e => e.reason === 'l4_odd_lot_book_not_ready' && e.status === 'quote_unavailable')
    assert.equal(blocked.length, 1, JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.deepEqual(JSON.parse(JSON.parse(blocked[0].detail_json).detail).reasons, ['missing_l5_quote'])
    assert.equal(x.f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_positions').get()?.n, 0)
  } finally { x.f.close() }
})

test('#710 T2 replay: stale odd-lot book logs execution_book_stale_or_incomplete instead of missing_l5_quote', { skip }, async () => {
  const x = await nativeEntry({ ...RELOCK, oddBookStaleMs: 5_000 })
  try {
    x.at('09:25:00')
    await x.run()
    assert.deepEqual(x.buys(), [])
    const blocked = x.events().filter(e => e.reason === 'l4_odd_lot_book_not_ready' && e.status === 'quote_unavailable')
    assert.equal(blocked.length, 1, JSON.stringify(x.events().map(e => [e.status, e.reason])))
    const quality = JSON.parse(JSON.parse(blocked[0].detail_json).detail)
    assert.equal(quality.status, 'blocked')
    assert.deepEqual(quality.reasons, ['execution_book_stale_or_incomplete'])
  } finally { x.f.close() }
})

test('#710 T1 entry wiring (mC): KV executionQuoteMaxAgeMs.l5OddLot=5000 rejects 7000ms odd-lot symbol_event; default 10000ms fills', { skip }, async () => {
  const tight = await nativeEntry({
    ...RELOCK,
    executionQuoteMaxAgeMs: { book: 1500, l5Board: 3000, l5OddLot: 5000, signal: 90_000 },
    oddBookSymbolEventSourceAgeMs: 7_000,
  })
  try {
    tight.at('09:25:00')
    await tight.run()
    assert.deepEqual(tight.buys(), [])
    const blocked = tight.events().filter(e => e.reason === 'l4_odd_lot_book_not_ready' && e.status === 'quote_unavailable')
    assert.equal(blocked.length, 1, JSON.stringify(tight.events().map(e => [e.status, e.reason])))
    const quality = JSON.parse(JSON.parse(blocked[0].detail_json).detail)
    assert.equal(quality.status, 'blocked')
    assert.deepEqual(quality.reasons, ['execution_book_stale_or_incomplete'])
  } finally { tight.f.close() }

  const baseline = await nativeEntry({ ...RELOCK, oddBookSymbolEventSourceAgeMs: 7_000 })
  try {
    baseline.at('09:25:00')
    await baseline.run()
    assert.equal(baseline.buys().length, 1, 'default l5OddLot=10000 must accept 7000ms odd-lot symbol_event')
  } finally { baseline.f.close() }
})

test('#710 T3 entry wiring (mA): KV l5MinDepthLevels.oddLot=3 passes 3-level odd-lot book; default {5,5} marks degraded', { skip }, async () => {
  const relaxed = await nativeEntry({
    ...RELOCK,
    l5MinDepthLevels: { boardLot: 5, oddLot: 3 },
    oddBookDepthLevels: 3,
  })
  try {
    relaxed.at('09:25:00')
    await relaxed.run()
    assert.equal(relaxed.buys().length, 1, 'KV oddLot=3 must pass a 3-level odd-lot book with complete L1')
    assert.equal(relaxed.events().filter(e => e.reason === 'l4_odd_lot_book_not_ready').length, 0)
  } finally { relaxed.f.close() }

  const baseline = await nativeEntry({ ...RELOCK, oddBookDepthLevels: 3 })
  try {
    baseline.at('09:25:00')
    await baseline.run()
    assert.deepEqual(baseline.buys(), [])
    const blocked = baseline.events().filter(e => e.reason === 'l4_odd_lot_book_not_ready' && e.status === 'quote_unavailable')
    assert.equal(blocked.length, 1, JSON.stringify(baseline.events().map(e => [e.status, e.reason])))
    const quality = JSON.parse(JSON.parse(blocked[0].detail_json).detail)
    assert.equal(quality.status, 'degraded')
    assert.deepEqual(quality.reasons, ['l5_depth_incomplete'])
  } finally { baseline.f.close() }
})

test('#710 F2 board-lot entry wiring (xF): KV executionQuoteMaxAgeMs.l5Board=1500 rejects 2500ms board-lot symbol_event; default 3000ms fills', { skip }, async () => {
  const tight = await nativeEntry({
    executionQuoteMaxAgeMs: { book: 1500, l5Board: 1500, l5OddLot: 10000, signal: 90_000 },
    boardBookSymbolEventSourceAgeMs: 2_500,
  })
  try {
    tight.at('09:25:10')
    await tight.run()
    assert.deepEqual(tight.buys(), [], 'KV l5Board=1500 must reject 2500ms board-lot symbol_event')
  } finally { tight.f.close() }

  const baseline = await nativeEntry({ boardBookSymbolEventSourceAgeMs: 2_500 })
  try {
    baseline.at('09:25:10')
    await baseline.run()
    assert.equal(baseline.buys().length, 1, 'default l5Board=3000 must accept 2500ms board-lot symbol_event')
  } finally { baseline.f.close() }
})

test('#710 F2 board-lot depth wiring (xI): KV l5MinDepthLevels.boardLot=3 passes 3-level board-lot book; default {5,5} marks degraded', { skip }, async () => {
  const relaxed = await nativeEntry({
    l5MinDepthLevels: { boardLot: 3, oddLot: 5 },
    boardBookDepthLevels: 3,
  })
  try {
    relaxed.at('09:25:00')
    await relaxed.run()
    assert.equal(relaxed.buys().length, 1, 'KV boardLot=3 must pass a 3-level board-lot book with complete L1')
  } finally { relaxed.f.close() }

  const baseline = await nativeEntry({ boardBookDepthLevels: 3 })
  try {
    baseline.at('09:25:00')
    await baseline.run()
    assert.deepEqual(baseline.buys(), [], 'default {5,5} must reject 3-level board-lot book as degraded')
    const l5Event = baseline.events().find(e => String(e.detail_json ?? '').includes('l5_depth_incomplete'))
    assert.ok(l5Event, `expected l5_depth_incomplete event, got ${JSON.stringify(baseline.events().map(e => [e.status, e.reason]))}`)
  } finally { baseline.f.close() }
})

test('intraday_nav_marks_missing: a holding with no live quote and no previous-session close blocks the new buy', { skip }, async () => {
  const x = await nativeEntry({ held: { symbol: '3374', shares: 1000, previousClose: null } })
  try {
    // Card #1023: today's last trade (cached by the exit poll) now marks the holding first; here none was cached.
    const kvGet = x.f.env.KV.get.bind(x.f.env.KV) as any
    x.f.env.KV.get = (async (key: string, ...rest: any[]) => key === 'intraday:price:3374' ? null : kvGet(key, ...rest)) as any
    x.at('09:25:00')
    await x.run()
    assert.deepEqual(x.buys(), [])
    const blocked = x.events().filter(e => e.reason === 'intraday_nav_marks_missing')
    assert.equal(blocked.length, 1, JSON.stringify(x.events().map(e => [e.event_type, e.status, e.reason])))
    assert.equal(blocked[0].event_type, 'paper_order')
    assert.equal(blocked[0].status, 'blocked')
    assert.equal(blocked[0].source, 'intraday_nav_valuation')
    assert.deepEqual(JSON.parse(blocked[0].detail_json), { missing_symbols: ['3374'], fallback_price_date: x.S })
    // The entry never reached the allocator: no budget was sized against an unknown NAV.
    assert.ok(!x.events().some(e => e.status === 'allocator_buy'))
    assert.equal(x.f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='3374'").get()?.shares, 1000)
    // The pending buy stays active for the next check; the active-state snapshot carries the valuation stage.
    const kept = (await withPaperExecutionScope(x.f.ports, () => loadPendingBuySnapshot(x.f.env, x.T, { allowFallbackRecent: false }))).result
    assert.deepEqual(kept.pendingBuys.map(p => p.symbol), ['2330'])
    const meta = JSON.parse(x.f.kvs.get(`paper:pending_buys_meta:${x.T}`)!)
    assert.equal(meta.stage, 'intraday_nav_valuation')
    assert.equal(meta.reason, 'intraday_nav_marks_missing')
    assert.deepEqual(JSON.parse(meta.detail).missing_symbols, ['3374'])
  } finally { x.f.close() }
})

test("intraday_nav_marks_missing counter: today's last trade marks the holding without a previous-session close", { skip }, async () => {
  const x = await nativeEntry({ held: { symbol: '3374', shares: 1000, previousClose: null } })
  try {
    x.at('09:25:00')
    await x.run()
    assert.ok(!x.events('2330').some(e => e.reason === 'intraday_nav_marks_missing'))
    assert.equal(x.buys().length, 1)
  } finally { x.f.close() }
})

test('intraday_nav_marks_missing counter: the previous-session close marks the holding and the buy proceeds', { skip }, async () => {
  const x = await nativeEntry({ held: { symbol: '3374', shares: 1000, previousClose: 10 } })
  try {
    x.at('09:25:00')
    await x.run()
    assert.ok(!x.events('2330').some(e => e.reason === 'intraday_nav_marks_missing'))
    assert.ok(x.events().some(e => e.status === 'allocator_buy'), JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.equal(x.buys().length, 1)
  } finally { x.f.close() }
})

// KBAR-DIAG-1208: the entry decision carries bar_diagnostics only on rounds that read the symbol's minute bars.
test('bar_diagnostics: absent off the bar minute, present with the streaming check on the bar minute', { skip }, async () => {
  const x = await nativeEntry()
  try {
    const last = () => x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    x.at('09:22:00')
    await x.run()
    assert.equal(last()?.reason, 'swing_waiting_next_bar')
    assert.equal(JSON.parse(last()!.detail_json).bar_diagnostics, undefined)
    x.at('09:25:00')
    await x.run()
    const detail = JSON.parse(last()!.detail_json)
    assert.equal(detail.bar_source, 'streaming_start_label')
    assert.deepEqual({ ...detail.bar_diagnostics, subscribed_at: undefined }, { used: 'streaming', stream_fetch: 'ok', unusable: null,
      research_fallback: null, stream_n: 25, stream_first: '09:00', stream_last: '09:24', subscribed_at: undefined,
      complete_until: '09:25', missing_n: 0, missing: [], missing_last: null, research_n: null, research_last: null,
      filled_no_trade_minutes: 0, no_trade_leading_n: 0, fill_rejected_reason: null, restored_until: null, partial_minutes: [], research_whole_day_reason: null,
      patched_minutes_research: [], patched_n: 0, patched_zero_volume_n: 0, unpatched_n: 0, patch_error: null })
    assert.ok(new TextEncoder().encode(JSON.stringify(detail.bar_diagnostics)).length < 1100)
  } finally { x.f.close() }
})

// #729 D5 wiring (X3): paperSwingAssessment must forward provenNoTradeMinutes into swingInput so delayed-open
// stocks evaluate normally instead of deferring all day as swing_minutes_missing.
test('#729 D5 wiring: delayed open (09:02) with proven leading gaps evaluates bars=true and latches stream OR', { skip }, async () => {
  const x = await nativeEntry({ delayedOpenLeadMinutes: 2 })
  try {
    x.at('09:25:00')
    await x.run()
    const decision = x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.ok(decision, 'expected swing assessment decision event')
    assert.notEqual(decision.reason, 'swing_minutes_missing', 'D5 must forward provenNoTradeMinutes into assessSwingEntry')
    const detail = JSON.parse(decision.detail_json)
    assert.equal(detail.signal?.conditions?.bars, true)
    assert.equal(detail.bar_diagnostics?.no_trade_leading_n, 2)
    assert.equal(detail.bar_diagnostics?.research_n, null)
    assert.equal(detail.bar_diagnostics?.fill_rejected_reason, null)
    const latch = x.f.sqls.paper.prepare('SELECT or_high, or_low, source FROM paper_or_range_v1 WHERE account_id=1 AND trade_date=? AND symbol=?').get(x.T, '2330') as any
    assert.deepEqual({ ...latch }, { or_high: 20.4, or_low: 19.6, source: 'streaming_start_label' })
  } finally { x.f.close() }
})

// R14 runs on a second-breakout trade date. The first ATR signal completes on the 09:20 bar, so it
// triggers at 09:25; PAPER-EXEC-FILL-GAP E1: its deadline is the KV L4 entry deadline (13:20), not 09:55.
const R14 = { signalDate: '2026-10-16', tradeDate: '2026-10-19' }
async function latchedWithoutAuthorization(x: Awaited<ReturnType<typeof nativeEntry>>) {
  x.at('09:25:00')
  const assess = createSwingEntryAssessor(x.f.env, x.T, x.f.cfg.position.strongBreakoutMaxEntryChasePct,
    { entryDeadlineMs: l4EntryDeadlineMs(x.T, x.f.cfg), quoteMaxAgeMs: executionQuoteMaxAgeMs(x.f.cfg).signal })
  await withPaperExecutionScope(x.f.ports, () => assess(x.pending, 20))
  // A passed signal latched without its authorization (e.g. by the pre-R14 code), identical otherwise.
  x.f.sqls.paper.prepare("UPDATE paper_second_breakout_state_v2 SET evidence_json=json_remove(evidence_json,'$.authorization') WHERE symbol='2330'").run()
  const saved = await readSecondBreakout(x.f.env.PAPER_DB, 1, x.T, '2330')
  assert.equal(saved?.policy, SECOND_BREAKOUT_POLICY)
  assert.equal(saved?.status, 'passed')
  assert.equal(saved?.triggerMs, Date.parse(`${x.T}T09:25:00+08:00`))
  assert.equal(saved?.authorization, undefined)
}

test('R14 late: a passed signal latched without authorization is authorized off the bar minute, before its deadline, and buys', { skip }, async () => {
  const x = await nativeEntry(R14)
  try {
    await latchedWithoutAuthorization(x)
    x.at('09:27:00')
    await x.run()
    const saved = await readSecondBreakout(x.f.env.PAPER_DB, 1, x.T, '2330')
    assert.equal(saved?.authorization?.submitUntilMs, Date.parse(`${x.T}T13:20:00+08:00`))
    assert.equal(saved?.authorization?.signalMs, Date.parse(`${x.T}T09:25:00+08:00`))
    const decision = x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(decision?.status, 'pass', JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.notEqual(JSON.parse(decision!.detail_json).bar_source, 'saved_signal')
    const [buy, ...rest] = x.buys()
    assert.ok(buy, JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.equal(rest.length, 0)
    assert.equal(JSON.parse(buy.note).order_intent.executionConstraints.swingAuthorization.signalKey, `${x.T}:${saved!.triggerMs}`)
  } finally { x.f.close() }
})

test('R14 late counter: at the deadline the unauthorized signal stays unauthorized and nothing is bought', { skip }, async () => {
  const x = await nativeEntry(R14)
  try {
    await latchedWithoutAuthorization(x)
    x.at('13:20:00')
    await x.run()
    assert.equal((await readSecondBreakout(x.f.env.PAPER_DB, 1, x.T, '2330'))?.authorization, undefined)
    const decision = x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(decision?.status, 'defer')
    assert.equal(decision?.reason, 'swing_recovery_not_observed_live')
    assert.equal(JSON.parse(decision!.detail_json).bar_source, 'saved_signal')
    assert.deepEqual(x.buys(), [])
  } finally { x.f.close() }
})

// E1: after the original 30 minutes a late authorization waits for the bar minute (5x fewer re-reads). The fixture
// serves minute bars for the opening only, so 10:35 shows the re-evaluation reaching the bar source; authorizing to
// 13:20 and the price checks after it are covered in paperExecFillGap.test.ts.
test('E1 R14 late after 09:55: off the bar minute it waits without re-reading bars; on the bar minute it re-evaluates', { skip }, async () => {
  const x = await nativeEntry(R14)
  try {
    await latchedWithoutAuthorization(x)
    const last = () => x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    x.at('10:31:00')
    await x.run()
    assert.equal((await readSecondBreakout(x.f.env.PAPER_DB, 1, x.T, '2330'))?.authorization, undefined)
    assert.equal(last()?.reason, 'swing_waiting_next_bar', JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.equal(JSON.parse(last()!.detail_json).bar_source, 'unavailable')
    x.at('10:35:00')
    await x.run()
    assert.notEqual(last()?.reason, 'swing_waiting_next_bar')
    assert.notEqual(JSON.parse(last()!.detail_json).bar_source, 'saved_signal', 'a late authorization re-evaluates, not the saved-signal shortcut')
    assert.deepEqual(x.buys(), [])
  } finally { x.f.close() }
})

// L4-FILL-WINDOW-EXTEND (2072 11/27): the odd-lot book's 31 shares leave a remainder after the first fill at 09:25.
// E1: the signal's deadline is the KV entry deadline (13:20); the continuation deadline is fixed at the first fill from KV.
const WINDOW = { ...R14, ...RELOCK }
async function firstFill(x: Awaited<ReturnType<typeof nativeEntry>>) {
  x.at('09:25:00')
  await x.run()
  const [buy, ...rest] = x.buys()
  assert.ok(buy, JSON.stringify(x.events().map(e => [e.status, e.reason])))
  assert.equal(rest.length, 0)
  const note = JSON.parse(buy.note), original = note.entry_authorization
  assert.equal(buy.shares, 31)
  assert.ok(x.events().some(e => e.status === 'partially_filled' && e.reason === 'l4_target_remaining'))
  assert.equal(original.expiresAtMs, Date.parse(`${x.T}T13:20:00+08:00`), 'the authorization keeps the signal deadline')
  assert.equal(note.entry_continuation_until_ms, Date.parse(`${x.T}T13:20:00+08:00`))
  return { note, original }
}
const setDeadline = (x: Awaited<ReturnType<typeof nativeEntry>>, value: unknown) => {
  (x.f.cfg.position as any).l4EntryContinuationDeadline = value
  x.f.kvs.set('trading:config', JSON.stringify(x.f.cfg))
}

test('L4-FILL-WINDOW-EXTEND: a continuation after the first fill buys past the 30-minute window, to the deadline fixed at the first fill', { skip }, async () => {
  const x = await nativeEntry(WINDOW)
  try {
    const { note, original } = await firstFill(x)
    // An intraday KV change does not move the deadline fixed at the first fill.
    setDeadline(x, '10:00')
    x.at('10:30:00')
    await x.run()
    const orders = x.buys()
    assert.deepEqual(orders.map(o => o.shares), [31, 31], JSON.stringify(x.events().slice(-12).map(e => [e.status, e.reason])))
    assert.ok(orders[1].price <= original.maxPrice)
    for (const o of orders) {
      assert.deepEqual(JSON.parse(o.note).entry_authorization, original, 'the original authorization is never rewritten')
      assert.equal(JSON.parse(o.note).entry_continuation_until_ms, note.entry_continuation_until_ms)
    }
    // Nothing at or after the fixed 13:20 deadline.
    x.at('13:20:00')
    await x.run()
    assert.equal(x.buys().length, 2)
    const decision = x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(decision?.reason, 'swing_recovery_expired')
  } finally { x.f.close() }
})

// PAPER-EXEC-FILL-GAP E1 (11/25 2233/6472): a first entry blocked only by its book through the old 30-minute
// window now buys once the book is ready, at the authorization's price, until the KV entry deadline.
test('E1: a first entry blocked past 09:55 buys when its book returns, within the authorized price', { skip }, async () => {
  const opts = { ...WINDOW, oddBookDown: true }
  const x = await nativeEntry(opts)
  try {
    x.at('09:25:00')
    await x.run()
    assert.deepEqual(x.buys(), [])
    opts.oddBookDown = false
    x.at('10:30:00')
    await x.run()
    const [buy, ...rest] = x.buys()
    assert.ok(buy, JSON.stringify(x.events().slice(-12).map(e => [e.status, e.reason])))
    assert.equal(rest.length, 0)
    const auth = JSON.parse(buy.note).entry_authorization
    assert.equal(auth.expiresAtMs, Date.parse(`${x.T}T13:20:00+08:00`))
    assert.ok(buy.price <= auth.maxPrice)
  } finally { x.f.close() }
})

test('E1 counter: a first entry whose book stays down until the deadline buys nothing', { skip }, async () => {
  const opts = { ...WINDOW, oddBookDown: true }
  const x = await nativeEntry(opts)
  try {
    x.at('09:25:00')
    await x.run()
    opts.oddBookDown = false
    x.at('13:20:00')
    await x.run()
    assert.deepEqual(x.buys(), [], 'nothing at or after the 13:20 deadline')
    const decision = x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(decision?.reason, 'swing_recovery_expired')
  } finally { x.f.close() }
})

test('L4-FILL-WINDOW-EXTEND counter: an invalid KV deadline fails the trading config closed', { skip }, async () => {
  const x = await nativeEntry(WINDOW)
  try {
    await firstFill(x)
    setDeadline(x, '13:30')
    x.at('10:30:00')
    await assert.rejects(x.run(), /l4EntryContinuationDeadline/)
    assert.equal(x.buys().length, 1)
  } finally { x.f.close() }
})

// OR15-L4 single owner (11/25 6472/2233): the canonical market risk reaches entries only through the L4 plan cap
// (riskExposureCap) and the black halt; OR15 and the pre-trade policy repeat no level gate.
const marketEvents = (x: Awaited<ReturnType<typeof nativeEntry>>) => x.events().map(e => [e.event_type, e.status, e.reason])
test('OR15-L4 red: the plan sized under the red cap buys; no or15_market_risk_guard defer or red requote', { skip }, async () => {
  const x = await nativeEntry({ marketLevel: { level: 'red', score: 77.8 } })
  try {
    const account = (await withPaperExecutionScope(x.f.ports, () => captureL4AccountContext(x.f.env, x.S))).result
    assert.equal(account.risk_limits.exposure_cap, RISK_CONFIG_FIXTURE.portfolio.redTargetExposure)
    assert.ok(Object.values(x.plan.weights as Record<string, number>).reduce((a, b) => a + b, 0)
      <= RISK_CONFIG_FIXTURE.portfolio.redTargetExposure + 1e-8)
    x.at('09:25:00')
    await x.run()
    const reasons = x.events().map(e => e.reason)
    assert.ok(!reasons.includes('or15_market_risk_guard'), JSON.stringify(marketEvents(x)))
    assert.ok(!reasons.some(r => /^market_risk_(red|black)$|^risk_requote_exhausted/.test(String(r))), JSON.stringify(marketEvents(x)))
    const allocator = x.events().find(e => e.status === 'allocator_buy')
    assert.equal(allocator?.reason, 'l4_target_reconciliation', JSON.stringify(marketEvents(x)))
    assert.match(JSON.parse(allocator!.detail_json).detail, /market_risk_level=red/)
    const [buy, ...rest] = x.buys()
    assert.ok(buy, JSON.stringify(marketEvents(x)))
    assert.equal(rest.length, 0)
  } finally { x.f.close() }
})

// B2 (Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是唯一降風險 owner): under RED and a P5 loss
// streak E is red target x P5 0.5 (merge A), and the entry consumer sizes the name off that same share of E as the
// plan's name_cap; the circuit gauge does not cut it a second time.
const shareOfE = (E: number) => Math.min(RISK_CONFIG_FIXTURE.position.maxSingleNamePct,
  RISK_CONFIG_FIXTURE.position.maxSingleNamePct / RISK_CONFIG_FIXTURE.portfolio.greenTargetExposure * E)
test('B2 entry: RED + P5 sizes name_cap as a fixed share of E and sizes the new buy at that cap', { skip }, async () => {
  // E = .20 x .5 = .10 gives a .0263 name cap: at 1M NAV that is under the 30k minimum position, so the fixture runs
  // on 3M (cap ~79k) to exercise the sizing rather than the minimum-position floor.
  const x = await nativeEntry({ marketLevel: { level: 'red', score: 77.8 }, p5Stops: true, cash: 3_000_000 })
  try {
    const account = (await withPaperExecutionScope(x.f.ports, () => captureL4AccountContext(x.f.env, x.S))).result
    const redCap = shareOfE(RISK_CONFIG_FIXTURE.portfolio.redTargetExposure * .5)
    assert.ok(Math.abs(account.risk_limits.name_cap - redCap) < 1e-12, String(account.risk_limits.name_cap))
    assert.equal(account.risk_limits.exposure_cap, RISK_CONFIG_FIXTURE.portfolio.redTargetExposure * .5)
    x.at('09:25:00')
    await x.run()
    assert.ok(x.buys().length > 0, JSON.stringify(marketEvents(x)))
    // The fixture book is one lot deep per level, so the fill is partial; the sizing is the allocator's target.
    const allocator = x.events().find(e => e.status === 'allocator_buy')
    const detail = String(JSON.parse(allocator!.detail_json).detail)
    const sizedCap = Number(/max_pct_portfolio=([0-9.e-]+)/.exec(detail)![1])
    assert.ok(Math.abs(sizedCap - redCap) < 1e-12, detail)
    const target = Number(/target=(\d+(?:\.\d+)?)/.exec(detail)![1])
    assert.ok(target > 0 && target <= redCap * account.nav + 1e-6, `target ${target} vs ${redCap} x NAV ${account.nav}`)
  } finally { x.f.close() }
})

// Wei 12/07: minPositionValue sizes the position. A whole-lot first fill under it buys when the L4 authorization
// (first lot + odd-lot continuation) reaches it at the limit price, and the gate records why.
function assertMinPositionByAuthorizedTotal(x: Awaited<ReturnType<typeof nativeEntry>>, minValue: number) {
  const [buy, ...rest] = x.buys()
  assert.ok(buy, JSON.stringify(marketEvents(x)))
  assert.equal(rest.length, 0)
  assert.equal(buy.shares % 1000, 0, 'the first order is whole lots')
  assert.ok(buy.shares * buy.price < minValue, `first fill ${buy.shares * buy.price} is under the minimum`)
  const auth = JSON.parse(buy.note).entry_authorization
  assert.ok(auth.requestedShares > buy.shares, 'the odd-lot remainder is left to the continuation')
  assert.ok(auth.requestedShares * auth.maxPrice >= minValue, `authorized ${auth.requestedShares} x ${auth.maxPrice}`)
  const gate = x.events().find(e => e.reason === 'min_position_by_authorized_total')
  assert.ok(gate, JSON.stringify(marketEvents(x)))
  assert.match(JSON.parse(gate!.detail_json).detail, new RegExp(`authorized_shares=${auth.requestedShares};`))
}

// Wei 12/06 + 11/30: P7 multiplies on the share-of-E cap for new buys only; the plan's name_cap leaves P7 out.
// Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. At 1M NAV the RED cap is ~52.6k, over the 30k minimum, and
// x layer7ScaleRatio 0.3 it is ~15.8k, under it: the new buy is sized at minPositionValue (not allocator_budget_below_min)
// and buys one lot now, its authorized odd-lot remainder after.
test('P7 entry under RED: P7 shrinks the RED share of E down to minPositionValue, never to a buy stop; the plan name_cap leaves P7 out', { skip }, async () => {
  const x = await nativeEntry({ marketLevel: { level: 'red', score: 77.8 }, p7Streak: true })
  try {
    const account = (await withPaperExecutionScope(x.f.ports, () => captureL4AccountContext(x.f.env, x.S))).result
    const redCap = shareOfE(RISK_CONFIG_FIXTURE.portfolio.redTargetExposure)
    assert.ok(Math.abs(account.risk_limits.name_cap - redCap) < 1e-12, String(account.risk_limits.name_cap))
    const minValue = x.f.cfg.position.minPositionValue
    assert.ok(redCap * account.nav >= minValue && redCap * x.f.cfg.circuit.layer7ScaleRatio * account.nav < minValue,
      `fixture must put the RED cap over and the P7 cap under ${minValue}`)
    x.at('09:25:00')
    await x.run()
    const allocator = x.events().find(e => e.status === 'allocator_buy')
    assert.ok(allocator, JSON.stringify(marketEvents(x)))
    const detail = String(JSON.parse(allocator!.detail_json).detail)
    const p7Cap = Number(/max_pct_portfolio=([0-9.e-]+)/.exec(detail)![1])
    assert.ok(p7Cap > redCap * x.f.cfg.circuit.layer7ScaleRatio && p7Cap < redCap, detail)
    const target = Number(/target=(\d+(?:\.\d+)?)/.exec(detail)![1])
    assert.ok(target >= minValue && target < minValue + 1, `target ${target} vs minPositionValue ${minValue}`)
    const budget = Number(/budget=(\d+(?:\.\d+)?)/.exec(detail)![1])
    assert.ok(budget >= minValue, `budget ${budget} vs minPositionValue ${minValue}`)
    assert.ok(!x.events().some(e => e.reason === 'allocator_budget_below_min'), JSON.stringify(marketEvents(x)))
    assertMinPositionByAuthorizedTotal(x, minValue)
  } finally { x.f.close() }
})

// Wei 12/07: a green L4 target of 35k at price 20 (437,500 NAV x the plan's 8% weight) buys one 20k lot now and the
// rest as its continuation; before, the 20k first fill under the 30k minimum blocked it on every tick.
test('Minimum position: a 35k L4 target at price 20 buys its first lot on the authorized total', { skip }, async () => {
  const x = await nativeEntry({ cash: 437_500, minPositionValue: 30_000 })
  try {
    x.at('09:25:00')
    await x.run()
    const allocator = x.events().find(e => e.status === 'allocator_buy')
    assert.ok(allocator, JSON.stringify(marketEvents(x)))
    const target = Number(/target=(\d+(?:\.\d+)?)/.exec(String(JSON.parse(allocator!.detail_json).detail))![1])
    assert.ok(target >= 30_000 && target < 40_000, String(target))
    assertMinPositionByAuthorizedTotal(x, 30_000)
  } finally { x.f.close() }
})

// Wei 11/30 "P7 維持現行做法（只影響新買）": P7 scales the new-buy name cap by layer7ScaleRatio (0.25 x 0.3); the
// account context the plan and the de-risk owner read keeps E and name_cap without it.
test('P7 entry: a fired P7 sizes the new buy at maxSingleNamePct x layer7ScaleRatio; the account E and name_cap do not move', { skip }, async () => {
  const x = await nativeEntry({ p7Streak: true })
  try {
    const account = (await withPaperExecutionScope(x.f.ports, () => captureL4AccountContext(x.f.env, x.S))).result
    assert.equal(account.risk_limits.name_cap, RISK_CONFIG_FIXTURE.position.maxSingleNamePct)
    assert.equal(account.risk_limits.exposure_cap, RISK_CONFIG_FIXTURE.portfolio.greenTargetExposure)
    x.at('09:25:00')
    await x.run()
    const allocator = x.events().find(e => e.status === 'allocator_buy')
    assert.ok(allocator, JSON.stringify(marketEvents(x)))
    const detail = String(JSON.parse(allocator!.detail_json).detail)
    const p7Cap = RISK_CONFIG_FIXTURE.position.maxSingleNamePct * x.f.cfg.circuit.layer7ScaleRatio
    assert.match(detail, new RegExp(`max_pct_portfolio=${p7Cap}(;|$)`))
    const target = Number(/target=(\d+(?:\.\d+)?)/.exec(detail)![1])
    assert.ok(Math.abs(target - p7Cap * account.nav) < 1e-6, `target ${target} vs ${p7Cap} x NAV ${account.nav}`)
  } finally { x.f.close() }
})

for (const blackHaltsNewBuys of [true, false]) test(`OR15-L4 black (blackHaltsNewBuys=${blackHaltsNewBuys}): the plan owner blocks the buy without an execution level gate`, { skip }, async () => {
  const x = await nativeEntry()
  try {
    // The plan was sealed green; the market turns black before the entry check.
    x.f.sqls.market.prepare("UPDATE market_regime_factor_packets SET level='black',score=95 WHERE date=?").run(x.S)
    x.f.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE,
      portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, blackHaltsNewBuys } }))
    x.at('09:25:00')
    await x.run()
    assert.deepEqual(x.buys(), [], JSON.stringify(marketEvents(x)))
    assert.equal(x.f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_positions').get()?.n, 0)
    const reasons = x.events().map(e => e.reason)
    assert.ok(!reasons.includes('or15_market_risk_guard'))
    if (blackHaltsNewBuys) assert.ok(reasons.includes('portfolio_risk_halt'), JSON.stringify(marketEvents(x)))
    else {
      // Without the halt, black's 0 exposure cap is what leaves the L4 target with no budget.
      const skipped = x.events().find(e => e.status === 'allocator_skip')
      assert.equal(skipped?.reason, 'l4_target_met_or_cash_reserved', JSON.stringify(marketEvents(x)))
      assert.match(JSON.parse(skipped!.detail_json).detail, /market_risk_level=black/)
    }
  } finally { x.f.close() }
})

// L4-FILL-WINDOW-EXTEND, non-swing owner (or15_vwap_v1): the authorization expires 60 seconds after the first order,
// but the first fill fixes the same KV continuation deadline (13:20). Each continuation order still needs the owner's own
// fresh OR15 signal; only the remainder's size and price cap come from the original authorization.
test('L4-FILL-WINDOW-EXTEND non-swing owner: after the first fill a continuation buys on a fresh OR15 signal until the KV deadline', { skip }, async () => {
  const opts: Options = { ...R14, cash: 250_000, last: 20.1, boardAsk: 20.1, oddAsk: 20.1, recrossAt: '09:20' }
  const x = await nativeEntry(opts)
  try {
    x.f.env.PAPER_INTRADAY_ENTRY_OWNER = 'or15_vwap_v1'
    x.at('09:22:00')
    await x.run()
    const [first, ...none] = x.buys()
    assert.ok(first, JSON.stringify(x.events().map(e => [e.status, e.reason])))
    assert.equal(none.length, 0)
    const note = JSON.parse(first.note), original = note.entry_authorization
    assert.equal(first.shares, 31)
    assert.equal(original.expiresAtMs, Date.parse(`${x.T}T09:23:00+08:00`), 'a non-swing authorization keeps its 60-second order window')
    assert.equal(note.entry_continuation_until_ms, Date.parse(`${x.T}T13:20:00+08:00`))
    // Without a fresh OR15 signal (the bars end at 09:20) the remainder waits; the continuation does not bypass the owner.
    x.at('10:30:00')
    await x.run()
    assert.equal(x.buys().length, 1)
    // A fresh OR15 crossover at 10:28 buys the remainder past the authorization's 60 seconds, under the original price cap.
    opts.recrossAt = '10:28'
    await x.run()
    const orders = x.buys()
    assert.deepEqual(orders.map(o => o.shares), [31, 31], JSON.stringify(x.events().slice(-12).map(e => [e.status, e.reason])))
    assert.ok(orders[1].price <= original.maxPrice)
    assert.ok(x.events().some(e => e.status === 'allocator_add' && e.reason === 'l4_target_reconciliation'))
    for (const o of orders) {
      assert.deepEqual(JSON.parse(o.note).entry_authorization, original)
      assert.equal(JSON.parse(o.note).entry_continuation_until_ms, note.entry_continuation_until_ms)
    }
    // At 13:20 a fresh signal no longer reopens the remainder.
    opts.recrossAt = '13:18'
    x.at('13:20:00')
    const before = x.events().length
    await x.run()
    assert.equal(x.buys().length, 2)
    const late = x.events().slice(before)
    assert.equal(late.filter(e => e.event_type === 'intraday_technical_decision').at(-1)?.reason, 'or15_vwap_breakout')
    assert.ok(late.some(e => e.status === 'allocator_skip' && e.reason === 'daily_plan_existing_position'),
      'the signal passed; past the deadline the holding is no longer a continuation')
  } finally { x.f.close() }
})

// ENTRY-BARS-1203: a stream subscribed after 09:00 missed the opening auction. Without research bars
// and without a stored latch there is no verified opening range, so nothing may be evaluated or latched.
const count = (x: Awaited<ReturnType<typeof nativeEntry>>, table: string) =>
  Number((x.f.sqls.paper.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get() as any).n)
const SIGNAL_LATCHES = ['paper_or_range_v1', 'paper_atr_once_v1', 'paper_second_breakout_state_v2', 'paper_second_breakout_signals_v2']

test('missed open, research down, no latch: defers swing_opening_range_unverified and latches nothing', { skip }, async () => {
  for (const dates of [{}, R14]) {
    const x = await nativeEntry({ ...dates, subscribedAt: '09:05' })
    try {
      x.at('09:25:00')
      const assess = createSwingEntryAssessor(x.f.env, x.T, x.f.cfg.position.strongBreakoutMaxEntryChasePct,
      { entryDeadlineMs: l4EntryDeadlineMs(x.T, x.f.cfg), quoteMaxAgeMs: executionQuoteMaxAgeMs(x.f.cfg).signal })
      const { result } = await withPaperExecutionScope(x.f.ports, () => assess(x.pending, 20))
      assert.deepEqual({ ...result.assessment }, { action: 'defer', reason: 'swing_opening_range_unverified', policy: SWING_POLICY_VERSION,
        orRangeSkip: 'stream_missed_open_research_unavailable', orRangeChange: 'not_latched', orRangeComputed: null }, x.T)
      await x.run()
      const decision = x.events().filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
      assert.equal(decision?.reason, 'swing_opening_range_unverified', x.T)
      assert.ok(!x.events().some(e => e.status === 'execution_blocked'), 'a waiting reason, not an execution blocker')
      assert.deepEqual(x.buys(), [])
      for (const table of SIGNAL_LATCHES) assert.equal(count(x, table), 0, `${x.T} ${table}`)
    } finally { x.f.close() }
  }
})

test('missed open with a stored latch: the round proceeds on the latched range', { skip }, async () => {
  const x = await nativeEntry({ subscribedAt: '09:05' })
  try {
    // An earlier round latched 19.9/19 from a pre-open stream; these bars alone would give 20/20.
    x.f.sqls.paper.prepare(`INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms,subscribed_at)
      VALUES(1,?,'2330',19.9,19,'streaming_start_label',?,?)`).run(x.T, Date.parse(`${x.T}T09:15:00+08:00`), `${x.T}T08:55:00.000+08:00`)
    x.at('09:25:00')
    const assess = createSwingEntryAssessor(x.f.env, x.T, x.f.cfg.position.strongBreakoutMaxEntryChasePct,
      { entryDeadlineMs: l4EntryDeadlineMs(x.T, x.f.cfg), quoteMaxAgeMs: executionQuoteMaxAgeMs(x.f.cfg).signal })
    const { result } = await withPaperExecutionScope(x.f.ports, () => assess(x.pending, 20))
    const a = result.assessment
    assert.notEqual(a.reason, 'swing_opening_range_unverified')
    assert.deepEqual([a.orRangeSkip, a.orRangeChange, a.orRangeSource, a.orRangeComputed],
      ['stream_missed_open_research_unavailable', 'unchanged', 'streaming_start_label', null])
    assert.deepEqual([a.orHigh, a.orLow], [19.9, 19], JSON.stringify(a))
    assert.equal(count(x, 'paper_atr_once_v1'), 1, 'the signal evaluation went on to the ATR-once latch')
  } finally { x.f.close() }
})
