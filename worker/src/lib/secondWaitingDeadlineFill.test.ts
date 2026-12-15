// #603 Phase 1-B (Card #644): Worker 13:20 second_waiting deadline limit fill tests (T-B1..T-B9 + EXPLAIN).
import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  SECOND_BREAKOUT_POLICY,
  SECOND_WAITING_DEADLINE_POLICY,
  assessSecondBreakout,
  authorizeSecondWaitingDeadline,
  recoverSecondWaitingDeadline,
  secondWaitingDeadlineWindow,
  type SecondBreakoutEvidence,
} from './paperSecondBreakout'
import {
  latchDeadlineAuthorization,
  latchSecondBreakout,
  readSecondBreakout,
} from './paperSecondBreakoutState'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import { swingExecutionAuthorization, swingExecutionRejection } from './paperSwingExecution'
import { SWING_POLICY_VERSION, type SwingEntryInput } from './paperSwingPolicy'
import {
  DEFAULT_TRADING_CONFIG,
  buildChampionTradingConfig,
  executionQuoteMaxAgeMs,
  l4EntryDeadlineMs,
  l4SecondWaitingDeadlineFillEnabled,
  validateTradingConfig,
  type TradingConfig,
} from './tradingConfig'
import { runIntradayCheck, entryMinPositionGate, entrySizingLot, minOrderTopUpBudget } from './paperEntryTasks'
import { checkL4RotationGate } from './l4RotationGate'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { replacePendingBuyState } from './pendingBuyStore'
import { withPaperExecutionScope } from './paperExecutionScope'
import { riskNameCap } from './riskPositionSizing'
import { validateOrder } from './validateOrder'
import { normalizeTwLimitPrice } from './twMarketRules'

const MIN = 60_000
const DAY = '2026-10-16'
const PREV = '2026-10-15'
const at = (clock: string, day = DAY) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)

function makeWeakWaitingEvidence(day = DAY): SecondBreakoutEvidence {
  const open = at('09:00', day)
  // 5 five-min bars: 09:00-09:14 OR15=100, 09:15-09:19 dips to 99.5 (no OR touch), 09:20-09:24 returns to 100 =>
  // firstSignalMs=09:25 (5 bars => no prior-day ATR warmup needed), delta=0 <= 1.5*ATR5 => weak_waiting.
  const bars = [100, 100, 100, 99.5, 100].flatMap((close, n) =>
    Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * MIN, open: close, high: close, low: close, close, volume: 100 })),
  )
  const input: SwingEntryInput = {
    tradeDate: day,
    nowMs: open + 25 * MIN,
    label: 'start',
    bars,
    benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100,
    benchmarkPreviousClose: 100,
    previousSession: PREV,
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({
      date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10),
      close: i === 59 ? 100 : 98,
    })),
    quote: { price: 101, observedAtMs: open + 25 * MIN },
    limitUp: 110,
    maxBuyPrice: 101.5,
    boughtToday: false,
    alreadyHeld: false,
    planReady: true,
    candidateAllowed: true,
    orRange: { high: 100, low: 99 },
    quoteMaxAgeMs: 90_000,
    entryDeadlineMs: at('13:20', day),
  }
  const ev = assessSecondBreakout(input)
  assert.equal(ev.status, 'weak_waiting')
  assert.equal(ev.firstSignalMs, open + 25 * MIN)
  return ev
}

function makeDeadlineSwingInput(overrides: Partial<SwingEntryInput> = {}): SwingEntryInput {
  const day = overrides.tradeDate ?? DAY
  const open = at('09:00', day)
  const bars = Array.from({ length: 260 }, (_, i) => ({
    startMs: open + i * MIN, open: 100, high: 100, low: 99, close: 100, volume: 100,
  }))
  return {
    tradeDate: day,
    nowMs: at('13:20:05', day),
    label: 'start',
    bars,
    benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100,
    benchmarkPreviousClose: 100,
    previousSession: PREV,
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({
      date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10),
      close: i === 59 ? 100 : 98,
    })),
    quote: { price: 101, observedAtMs: at('13:20:05', day) },
    limitUp: 110,
    maxBuyPrice: 101.5,
    boughtToday: false,
    alreadyHeld: false,
    planReady: true,
    candidateAllowed: true,
    orRange: { high: 100, low: 99 },
    quoteMaxAgeMs: 90_000,
    entryDeadlineMs: at('13:20', day),
    ...overrides,
  }
}

type RuntimeFixtureOpts = {
  symbols?: string[]
  deadlineFill?: boolean | undefined
  deadlineHHMM?: string
  priceBySymbol?: Record<string, number>
  askBySymbol?: Record<string, number>
  orHighBySymbol?: Record<string, number>
  prevCloseBySymbol?: Record<string, number>
  planWeights?: Record<string, number>
  noPlanReview?: boolean
  kbarsDownSymbols?: string[]
  bookDownSymbols?: string[]
  alreadyHeldSymbols?: string[]
  boughtTodaySymbols?: string[]
  weakWaitingSymbols?: string[]
}

async function createDeadlineRuntimeFixture(opts: RuntimeFixtureOpts = {}) {
  const symbols = opts.symbols ?? ['2327']
  const f = l4NativeFixture()
  const id = 'a'.repeat(64)
  f.ports.nowMs = at('13:20:05')
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.ops.prepare("INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')")
    .run(PREV, 'fix-' + PREV, DAY, 'fix-' + DAY)

  const dates: string[] = []
  for (let ms = Date.parse(PREV + 'T00:00:00Z'); dates.length < 60; ms -= 86400000) {
    if (![0, 6].includes(new Date(ms).getUTCDay())) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),(?,30000,10,'green')").run(PREV, dates.at(-2)!)
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(PREV)
  f.sqls.market.prepare("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)")
    .run(PREV, PREV + 'T14:00:00Z')
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: PREV, computedAt: PREV + 'T14:00:00Z' })))
  f.seedRiskQuality(PREV)
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: PREV + 'T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
    .run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum)
  useV2PrivatePolicy(f.cfg, { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 })
  if (opts.deadlineFill !== undefined) f.cfg.position.l4SecondWaitingDeadlineFill = opts.deadlineFill
  if (opts.deadlineHHMM !== undefined) f.cfg.position.l4EntryContinuationDeadline = opts.deadlineHHMM
  f.kvs.set('trading:config', JSON.stringify(f.cfg))

  f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(100,'0050','benchmark','TWSE','ETF')").run()
  for (const d of dates) f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(100,?,?)').run(d, d === dates.at(-1) ? 100 : 98)

  symbols.forEach((sym, idx) => {
    const stockId = 200 + idx
    const prevClose = opts.prevCloseBySymbol?.[sym] ?? 100
    f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(?,?,?,'TWSE',?)").run(stockId, sym, 'fix-' + sym, 'SEC' + idx)
    for (const d of dates.slice(-25)) {
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?)')
        .run(stockId, d, prevClose, prevClose * 1.01, prevClose * 0.99, prevClose, prevClose, 5_000_000)
    }
  })

  const weights: Record<string, number> = {}
  const targets: Record<string, any> = {}
  for (const sym of symbols) {
    const w = opts.planWeights?.[sym] ?? 0.12
    weights[sym] = w
    targets[sym] = { weight: w, current_weight: 0, locked: false, expected_return_gross: 0.03 }
  }
  const basePlan: any = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'private_research',
    account_id: 1,
    signal_date: PREV,
    plan_id: id,
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    l3_identity: l3,
    nav_at_decision: 1_000_000,
    account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights,
    targets,
    constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: symbols.length, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, basePlan.signal_date, basePlan.policy_identity, 'f'.repeat(64), JSON.stringify(basePlan))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  const review = await sealDailyReview({ plan: basePlan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  if (!opts.noPlanReview) {
    await persistDailyReview(f.env.PAPER_DB, basePlan, review, review.finalizedAtMs)
  }

  for (const sym of opts.weakWaitingSymbols ?? symbols) {
    const ev = makeWeakWaitingEvidence(DAY)
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, DAY, sym, ev))
    const orHigh = opts.orHighBySymbol?.[sym] ?? (opts.prevCloseBySymbol?.[sym] ?? 100)
    const orLow = Math.max(1, orHigh - 1)
    f.sqls.paper.prepare(`INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms,subscribed_at)
      VALUES(1,?,?,?,?,?,?,?)`).run(DAY, sym, orHigh, orLow, 'streaming_start_label', at('09:15'), `${DAY}T08:55:00.000+08:00`)
  }
  for (const sym of opts.alreadyHeldSymbols ?? []) {
    const px = opts.prevCloseBySymbol?.[sym] ?? 100
    f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,original_shares)
      VALUES(1,?,?,1000,?,?,?,?,1000)`).run(sym, 'held-' + sym, px, px, PREV, px * 0.92)
  }
  for (const sym of opts.boughtTodaySymbols ?? []) {
    const px = opts.priceBySymbol?.[sym] ?? 100
    f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
      VALUES(1,?,'buy',1000,?,?,?,'${DAY} 01:30:00')`).run(sym, px, px * 1000, JSON.stringify({ l4_plan_id: id }))
  }

  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: DAY,
    sourceRecoDate: PREV,
    status: 'ready',
    meta: { l4_plan_id: id },
    pendingBuys: symbols.map(sym => ({
      symbol: sym,
      name: 'fix-' + sym,
      signal: 'BUY',
      confidence: 0.7,
      ml_entry_price: opts.prevCloseBySymbol?.[sym] ?? 100,
      ml_stop_loss: (opts.prevCloseBySymbol?.[sym] ?? 100) * 0.92,
      ml_target1: null,
      ml_target2: null,
      reason: 'fixture',
      watch_points: ['l4_plan:' + id],
      debate_verdict: 'APPROVE',
      risk_pct: 0.01,
      kelly_pct: null,
    })),
  }))

  const kbarsDown = new Set(opts.kbarsDownSymbols ?? [])
  const bookDown = new Set(opts.bookDownSymbols ?? [])
  const weakSet = new Set(opts.weakWaitingSymbols ?? symbols)

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols, lot_type: 'odd_lot' })
    const makeQuote = (sym: string, odd: boolean) => {
      const ref = opts.prevCloseBySymbol?.[sym] ?? 100
      const last = opts.priceBySymbol?.[sym] ?? ref
      const ask = opts.askBySymbol?.[sym] ?? last
      const bid = Math.max(0.01, Math.round((ask - 0.5) * 100) / 100)
      return {
        symbol: sym, status: 'ok', source_time: time, received_at: time, confirmed_at: time,
        quote_age_ms: 0, source_age_ms: 0,
        lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
        last, price: last, open: ref, high: Math.max(ref, last), low: Math.min(ref, last), reference_price: ref, total_volume: 100000,
        bid, ask,
        bid_prices: [0, 1, 2, 3, 4].map(i => Math.round((bid - i * 0.5) * 100) / 100),
        ask_prices: [0, 1, 2, 3, 4].map(i => Math.round((ask + i * 0.5) * 100) / 100),
        bid_volume: 10000, ask_volume: 10000,
        bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
      }
    }
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) {
      const sym = symbols.find(s => url.includes('/' + s)) ?? symbols[0]
      if (bookDown.has(sym) && url.includes('/orderbook/')) return new Response('book 503', { status: 503 })
      return Response.json({ data: makeQuote(sym, odd) })
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
      const requested = symbols.filter(s => url.includes(s) || String(init?.body ?? '').includes(s))
      const targetSyms = requested.length ? requested : symbols
      if (url.includes('orderbooks') && targetSyms.every(s => bookDown.has(s))) return new Response('orderbooks 503', { status: 503 })
      const data: Record<string, any> = {}
      for (const s of targetSyms) {
        if (url.includes('orderbooks') && bookDown.has(s)) continue
        data[s] = makeQuote(s, odd)
      }
      return Response.json({ data })
    }
    if (url.includes('/l5-market-data')) {
      const quotes: Record<string, any> = {}
      for (const s of symbols) {
        if (bookDown.has(s)) continue
        quotes[s] = { ...makeQuote(s, odd), provider: 'shioaji_proxy_orderbook' }
      }
      return Response.json({ status: 'ok', quotes })
    }
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
    if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
    if (url.includes('/kbars/')) {
      const sym = url.includes('/0050') ? '0050' : (symbols.find(s => url.includes('/' + s)) ?? symbols[0])
      if (kbarsDown.has(sym)) return new Response('kbars 503', { status: 503 })
      const open = at('09:00')
      const ref = sym === '0050' ? 100 : (opts.prevCloseBySymbol?.[sym] ?? 100)
      const orHigh = sym === '0050' ? 100 : (opts.orHighBySymbol?.[sym] ?? ref)
      // If symbol is NOT weak_waiting (i.e. no_first_signal), keep bars below orHigh after 09:15 so firstSignal never forms.
      const isNoFirst = sym !== '0050' && !weakSet.has(sym)
      const data = Array.from({ length: 260 }, (_, i) => {
        // For weak_waiting: 09:00-09:14 at ref (OR15=orHigh), 09:15-09:19 dips 0.5% below orHigh, 09:20+ at ref =>
        // firstSignalMs=09:25 (5 bars, no warmup missing), delta=0 => stays weak_waiting through 13:20.
        const px = isNoFirst && i >= 15
          ? orHigh * 0.98
          : (sym !== '0050' && i >= 15 && i < 20 ? orHigh * 0.995 : ref)
        return {
          ts: new Date(open + i * MIN).toISOString(),
          open: px,
          high: i < 15 ? orHigh : px,
          low: Math.min(orHigh - 1, px),
          close: px,
          volume: 100,
        }
      })
      return Response.json({
        status: 'ok',
        source: 'streaming_tick_accumulator',
        completed_only: true,
        subscribed_at: `${DAY}T08:55:00.000+08:00`,
        data,
      })
    }
    if (url.includes('taifex')) return new Response('', { status: 503 })
    throw new Error('unseeded_source:' + url)
  }

  return {
    f,
    id,
    basePlan,
    review,
    run: () => withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env)),
    buys: (sym?: string) => (sym
      ? f.sqls.paper.prepare("SELECT * FROM paper_orders WHERE side='buy' AND symbol=? ORDER BY id").all(sym)
      : f.sqls.paper.prepare("SELECT * FROM paper_orders WHERE side='buy' ORDER BY id").all()) as any[],
    events: (sym?: string) => (sym
      ? f.sqls.paper.prepare('SELECT * FROM paper_execution_events WHERE symbol=? ORDER BY id').all(sym)
      : f.sqls.paper.prepare('SELECT * FROM paper_execution_events ORDER BY id').all()) as any[],
  }
}

// ─── T-B1: weak_waiting + firstSignalMs + 13:20 + price<=maxBuyPrice & <limitUp + plan wants => authorize & fill ──
test('T-B1: weak_waiting at 13:20 with KV enabled authorizes once, records deadline_fill audit, and fills via existing entry path', async () => {
  const x = await createDeadlineRuntimeFixture({
    symbols: ['2327'],
    deadlineFill: true,
    prevCloseBySymbol: { '2327': 100 },
    orHighBySymbol: { '2327': 100 },
    priceBySymbol: { '2327': 101 },
    askBySymbol: { '2327': 101 },
  })
  try {
    x.f.ports.nowMs = at('13:20:05')
    await x.run()
    const saved = await readSecondBreakout(x.f.env.PAPER_DB, 1, DAY, '2327')
    assert.equal(saved?.status, 'weak_waiting')
    assert.equal(saved?.deadlineAuthorization?.recoveryPolicy, SECOND_WAITING_DEADLINE_POLICY)
    assert.equal(saved?.deadlineAuthorization?.signalKey, `${DAY}:deadline`)
    assert.equal(saved?.deadlineAuthorization?.signalMs, at('13:20'))
    assert.equal(saved?.deadlineAuthorization?.submitUntilMs, at('13:21'))

    const tech = x.events('2327').filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.ok(tech)
    assert.equal(tech.status, 'pass')
    const detail = JSON.parse(tech.detail_json)
    assert.deepEqual(detail.deadline_fill, { eligible: true, reason: 'swing_second_waiting_deadline_fill' })

    const buys = x.buys('2327')
    assert.equal(buys.length, 1, JSON.stringify(x.events('2327').map(e => [e.event_type, e.status, e.reason])))
    const note = JSON.parse(buys[0].note)
    assert.equal(note.order_intent.executionConstraints.swingAuthorization.triggerKind, 'deadline_second_waiting')
    assert.equal(note.order_intent.executionConstraints.swingAuthorization.signalKey, `${DAY}:deadline`)
    assert.ok(buys[0].shares * buys[0].price >= 30_000)
  } finally { x.f.close() }
})

// ─── T-B2: swing_atr_waiting_first_signal (no_first_signal / missing firstSignalMs) MUST NOT authorize ─────────────
test('T-B2: no_first_signal (waiting / missing firstSignalMs) is never authorized at deadline', async () => {
  const waitingEv: SecondBreakoutEvidence = {
    policy: SECOND_BREAKOUT_POLICY,
    effectiveDate: '2026-10-15',
    status: 'waiting',
    reason: 'swing_atr_waiting_first_signal',
    evaluatedMs: at('13:20'),
    signals: [],
  }
  const decisionWaiting = authorizeSecondWaitingDeadline(makeDeadlineSwingInput(), waitingEv)
  assert.equal(decisionWaiting.action, 'defer')
  assert.equal(decisionWaiting.reason, 'deadline_not_second_waiting')

  // Forged weak_waiting without finite firstSignalMs must also be rejected in both authorize and execution auth.
  const noFirstSignalEv: SecondBreakoutEvidence = {
    ...makeWeakWaitingEvidence(),
    firstSignalMs: undefined,
  }
  assert.equal(authorizeSecondWaitingDeadline(makeDeadlineSwingInput(), noFirstSignalEv).action, 'defer')
  const validDecision = authorizeSecondWaitingDeadline(makeDeadlineSwingInput(), makeWeakWaitingEvidence())
  assert.equal(validDecision.action, 'pass')
  const forgedDecision = { ...validDecision, atrOnce: { ...noFirstSignalEv, deadlineAuthorization: validDecision } }
  assert.equal(swingExecutionAuthorization(forgedDecision as any, at('13:20')), null)

  // End-to-end: symbol without first signal at 13:20 places 0 orders and latches nothing.
  const x = await createDeadlineRuntimeFixture({
    symbols: ['2327'],
    deadlineFill: true,
    weakWaitingSymbols: [],
    prevCloseBySymbol: { '2327': 100 },
    orHighBySymbol: { '2327': 100 },
    priceBySymbol: { '2327': 98 },
    askBySymbol: { '2327': 98 },
  })
  try {
    x.f.ports.nowMs = at('13:20:05')
    await x.run()
    assert.equal(x.buys('2327').length, 0)
    assert.equal(await readSecondBreakout(x.f.env.PAPER_DB, 1, DAY, '2327'), null)
    const tech = x.events('2327').filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(JSON.parse(tech.detail_json).deadline_fill.eligible, false)
  } finally { x.f.close() }
})

// ─── T-B3: limit-up, > maxBuyPrice (12/08 3211), plan no longer wants, bought today, already held ────────────────
test('T-B3: limit-up, chase > maxBuyPrice (3211 shape), plan dropped, bought today, and already held never buy', async () => {
  const ev = makeWeakWaitingEvidence()
  // 1) Quote == limitUp
  const atLimit = authorizeSecondWaitingDeadline(makeDeadlineSwingInput({
    quote: { price: 110, observedAtMs: at('13:20:05') }, limitUp: 110, maxBuyPrice: 115,
  }), ev)
  assert.equal(atLimit.action, 'defer')
  assert.equal(atLimit.reason, 'swing_buy_at_limit')

  // 2) 12/08 3211 shape: orHigh=181.5, maxBuyPrice=185.0 (floor_tick(181.5*1.018)), quote=186.5 > 185.0
  const maxBuy3211 = normalizeTwLimitPrice(181.5 * 1.018, 'buy')
  assert.ok(maxBuy3211 <= 185.0 && maxBuy3211 >= 184.5)
  const chase3211 = authorizeSecondWaitingDeadline(makeDeadlineSwingInput({
    previousClose: 180,
    limitUp: 198,
    orRange: { high: 181.5, low: 179 },
    maxBuyPrice: 185.0,
    quote: { price: 186.5, observedAtMs: at('13:20:05') },
  }), ev)
  assert.equal(chase3211.action, 'defer')
  assert.equal(chase3211.reason, 'swing_chase_limit')

  // 3) End-to-end: plan dropped (weight=0), already held, bought today
  const xDropped = await createDeadlineRuntimeFixture({
    symbols: ['2327'], deadlineFill: true, planWeights: { '2327': 0 },
  })
  try {
    xDropped.f.ports.nowMs = at('13:20:05')
    await xDropped.run()
    assert.equal(xDropped.buys('2327').length, 0)
    assert.equal((await readSecondBreakout(xDropped.f.env.PAPER_DB, 1, DAY, '2327'))?.deadlineAuthorization, undefined)
    const tech = xDropped.events('2327').filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(JSON.parse(tech.detail_json).deadline_fill.reason, 'swing_plan_not_authorized')
  } finally { xDropped.f.close() }

  const xHeld = await createDeadlineRuntimeFixture({
    symbols: ['2327'], deadlineFill: true, alreadyHeldSymbols: ['2327'],
  })
  try {
    xHeld.f.ports.nowMs = at('13:20:05')
    await xHeld.run()
    assert.equal(xHeld.buys('2327').length, 0)
  } finally { xHeld.f.close() }

  const xBought = await createDeadlineRuntimeFixture({
    symbols: ['2327'], deadlineFill: true, boughtTodaySymbols: ['2327'],
  })
  try {
    xBought.f.ports.nowMs = at('13:20:05')
    await xBought.run()
    // Only the pre-seeded morning buy exists; no second buy at 13:20.
    assert.equal(xBought.buys('2327').length, 1)
  } finally { xBought.f.close() }
})

// ─── T-B4: time boundaries (13:19:59, 13:20:00, 13:20:59, 13:21:00) + custom KV deadline 13:00 ──────────────────
test('T-B4: exact 1-minute deadline window boundaries and custom KV deadline 13:00', () => {
  const ev = makeWeakWaitingEvidence()
  const runAt = (clock: string, deadlineClock = '13:20') => {
    const nowMs = at(clock)
    return authorizeSecondWaitingDeadline(makeDeadlineSwingInput({
      nowMs,
      entryDeadlineMs: at(deadlineClock),
      quote: { price: 101, observedAtMs: nowMs },
    }), ev)
  }
  assert.equal(runAt('13:19:59').action, 'defer')
  assert.equal(runAt('13:19:59').reason, 'deadline_window_not_open')

  const start = runAt('13:20:00')
  assert.equal(start.action, 'pass')
  assert.equal(start.signalMs, at('13:20:00'))
  assert.equal(start.submitUntilMs, at('13:21:00'))

  const end = runAt('13:20:59')
  assert.equal(end.action, 'pass')
  assert.equal(end.submitUntilMs, at('13:21:00'))

  const closed = runAt('13:21:00')
  assert.equal(closed.action, 'defer')
  assert.equal(closed.reason, 'deadline_window_closed')

  // Recovery and execution rejection also close strictly at 13:21:00.
  const latchedEv: SecondBreakoutEvidence = { ...ev, deadlineAuthorization: start }
  const recoveredAt59 = recoverSecondWaitingDeadline(latchedEv, {
    nowMs: at('13:20:59'), price: 101, observedAtMs: at('13:20:59'), planReady: true, candidateAllowed: true, quoteMaxAgeMs: 90_000,
  })!
  assert.equal(recoveredAt59.action, 'pass')
  const auth = swingExecutionAuthorization(recoveredAt59, at('13:20'))!
  assert.ok(auth)
  assert.equal(auth.triggerKind, 'deadline_second_waiting')
  assert.equal(swingExecutionRejection(auth, { nowMs: at('13:21:00'), fillPrice: 101, limitPrice: 101, limitUp: 110 }), 'swing_next_bar_submission_missed')
  assert.equal(recoverSecondWaitingDeadline(latchedEv, {
    nowMs: at('13:21:00'), price: 101, observedAtMs: at('13:21:00'), planReady: true, candidateAllowed: true, quoteMaxAgeMs: 90_000,
  })?.reason, 'swing_recovery_expired')

  // Custom KV deadline 13:00 -> [13:00:00, 13:01:00)
  assert.equal(runAt('12:59:59', '13:00').action, 'defer')
  const c00 = runAt('13:00:00', '13:00')
  assert.equal(c00.action, 'pass')
  assert.equal(c00.signalMs, at('13:00:00'))
  assert.equal(c00.submitUntilMs, at('13:01:00'))
  assert.equal(runAt('13:00:59', '13:00').action, 'pass')
  assert.equal(runAt('13:01:00', '13:00').action, 'defer')

  // Deadline >= 13:21 produces no window.
  assert.equal(secondWaitingDeadlineWindow(DAY, at('13:21:00')), null)
  // Mismatched expectedDeadlineMs fails closed.
  assert.equal(swingExecutionAuthorization(recoveredAt59, at('13:00')), null)
})

// ─── T-B5: KV switch unset, false, and non-boolean validation ────────────────────────────────────────────────────
test('T-B5: KV switch l4SecondWaitingDeadlineFill unset=false, not in DEFAULT, non-boolean fails validation & fail-closes', async () => {
  assert.ok(!('l4SecondWaitingDeadlineFill' in DEFAULT_TRADING_CONFIG.position))
  assert.ok(!('l4SecondWaitingDeadlineFill' in buildChampionTradingConfig({}).position))
  assert.equal(l4SecondWaitingDeadlineFillEnabled(DEFAULT_TRADING_CONFIG), false)
  assert.equal(l4SecondWaitingDeadlineFillEnabled({ position: { ...DEFAULT_TRADING_CONFIG.position, l4SecondWaitingDeadlineFill: false } }), false)
  assert.equal(l4SecondWaitingDeadlineFillEnabled({ position: { ...DEFAULT_TRADING_CONFIG.position, l4SecondWaitingDeadlineFill: true } }), true)
  for (const bad of ['true', 1, null, {}]) {
    assert.throws(() => l4SecondWaitingDeadlineFillEnabled({ position: { ...DEFAULT_TRADING_CONFIG.position, l4SecondWaitingDeadlineFill: bad as any } }),
      /l4_second_waiting_deadline_fill_invalid/)
    const cfg: TradingConfig = buildChampionTradingConfig({ position: { l4SecondWaitingDeadlineFill: bad } } as any)
    assert.ok(validateTradingConfig(cfg).includes('position.l4SecondWaitingDeadlineFill must be boolean'), `expected error for ${String(bad)}`)
  }
  for (const ok of [undefined, false, true]) {
    const cfg = buildChampionTradingConfig(ok === undefined ? {} : { position: { l4SecondWaitingDeadlineFill: ok } } as any)
    assert.ok(!validateTradingConfig(cfg).some(e => e.includes('l4SecondWaitingDeadlineFill')))
  }

  // Runtime: unset or false -> 0 orders, no latch, deadline_fill_disabled
  for (const flag of [undefined, false] as const) {
    const x = await createDeadlineRuntimeFixture({ symbols: ['2327'], deadlineFill: flag })
    try {
      x.f.ports.nowMs = at('13:20:05')
      await x.run()
      assert.equal(x.buys('2327').length, 0)
      assert.equal((await readSecondBreakout(x.f.env.PAPER_DB, 1, DAY, '2327'))?.deadlineAuthorization, undefined)
      const tech = x.events('2327').filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
      assert.equal(JSON.parse(tech.detail_json).deadline_fill.reason, 'deadline_fill_disabled')
    } finally { x.f.close() }
  }
})

// ─── T-B6: write-once latch, two rounds => 1 order, latchSecondBreakout preserves deadlineAuthorization, EXPLAIN 0 SCAN ─
test('T-B6: latch is write-once, preserved by latchSecondBreakout, 2 rounds in 13:20 => 1 order, and SQL EXPLAIN has 0 SCAN', async () => {
  const x = await createDeadlineRuntimeFixture({ symbols: ['2327'], deadlineFill: true })
  try {
    // 1) EXPLAIN QUERY PLAN: verify PK index SEARCH and zero SCAN on both UPDATE and SELECT.
    const updatePlan = x.f.sqls.paper.prepare(`EXPLAIN QUERY PLAN
      UPDATE paper_second_breakout_state_v2 SET evidence_json=?
      WHERE account_id=? AND trade_date=? AND symbol=? AND policy=? AND status='weak_waiting'
      AND json_extract(evidence_json,'$.deadlineAuthorization') IS NULL`).all('{}', 1, DAY, '2327', SECOND_BREAKOUT_POLICY) as any[]
    const selectPlan = x.f.sqls.paper.prepare(`EXPLAIN QUERY PLAN
      SELECT evidence_json FROM paper_second_breakout_state_v2
      WHERE account_id=? AND trade_date=? AND symbol=? AND policy=?`).all(1, DAY, '2327', SECOND_BREAKOUT_POLICY) as any[]
    const planText = [...updatePlan, ...selectPlan].map(r => String(r.detail ?? '')).join('\n')
    assert.ok(planText.includes('SEARCH paper_second_breakout_state_v2 USING INDEX'), planText)
    assert.ok(!/\bSCAN\b/.test(planText), 'EXPLAIN must have 0 SCAN:\n' + planText)

    // 2) Two rounds in the same 13:20 minute => one latched authorization, one buy order.
    x.f.ports.nowMs = at('13:20:05')
    await x.run()
    const afterFirst = await readSecondBreakout(x.f.env.PAPER_DB, 1, DAY, '2327')
    assert.ok(afterFirst?.deadlineAuthorization)
    const firstAuthJson = JSON.stringify(afterFirst!.deadlineAuthorization)

    // Second round at 13:20:30: already filled -> no second order, latch unchanged.
    x.f.ports.nowMs = at('13:20:30')
    await x.run()
    assert.equal(x.buys('2327').length, 1)
    assert.equal(JSON.stringify((await readSecondBreakout(x.f.env.PAPER_DB, 1, DAY, '2327'))?.deadlineAuthorization), firstAuthJson)

    // 3) Write-once SQL: attempting to overwrite with a different maxBuyPrice MUST keep original maxBuyPrice.
    const tampered = { ...afterFirst!.deadlineAuthorization!, maxBuyPrice: 999 }
    const afterTamper = await latchDeadlineAuthorization(x.f.env.PAPER_DB, 1, DAY, '2327', tampered)
    assert.equal(afterTamper.deadlineAuthorization?.maxBuyPrice, afterFirst!.deadlineAuthorization!.maxBuyPrice)

    // 4) latchSecondBreakout upsert on the same weak_waiting row MUST preserve existing deadlineAuthorization.
    const laterWeak: SecondBreakoutEvidence = { ...makeWeakWaitingEvidence(DAY), evaluatedMs: at('13:25') }
    const afterUpsert = await latchSecondBreakout(x.f.env.PAPER_DB, 1, DAY, '2327', laterWeak)
    assert.equal(JSON.stringify(afterUpsert.deadlineAuthorization), firstAuthJson)
  } finally { x.f.close() }
})

// ─── T-B7: every failure row in design B5 fails closed (0 orders for failing symbol; sibling unaffected) ─────────
test('T-B7: D1 timeout, latch readback mismatch, kbars 5xx, book 5xx, and missing plan all fail closed', async () => {
  // 1) D1 read timeout on paper_second_breakout_state_v2 -> or15_market_data_unavailable, 0 orders
  const xD1 = await createDeadlineRuntimeFixture({ symbols: ['2327'], deadlineFill: true })
  try {
    const origPrepare = xD1.f.env.PAPER_DB.prepare.bind(xD1.f.env.PAPER_DB)
    xD1.f.env.PAPER_DB.prepare = ((sql: string) => {
      if (sql.includes('paper_second_breakout_state_v2')) {
        return { bind: () => ({ first: async () => { throw new Error('D1_TIMEOUT') }, run: async () => { throw new Error('D1_TIMEOUT') } }) }
      }
      return origPrepare(sql)
    }) as any
    xD1.f.ports.nowMs = at('13:20:05')
    await xD1.run()
    assert.equal(xD1.buys('2327').length, 0)
    const tech = xD1.events('2327').filter(e => e.event_type === 'intraday_technical_decision' && e.source === SWING_POLICY_VERSION).at(-1)
    assert.equal(tech.reason, 'or15_market_data_unavailable')
  } finally { xD1.f.close() }

  // 2) Latch readback mismatch (UPDATE succeeds as no-op / returns row without deadlineAuthorization) -> throws & defers
  const xMismatch = await createDeadlineRuntimeFixture({ symbols: ['2327'], deadlineFill: true })
  try {
    const origPrepare = xMismatch.f.env.PAPER_DB.prepare.bind(xMismatch.f.env.PAPER_DB)
    xMismatch.f.env.PAPER_DB.prepare = ((sql: string) => {
      if (sql.startsWith('UPDATE paper_second_breakout_state_v2')) {
        return { bind: () => ({ run: async () => ({ success: true, meta: { changes: 0 } }) }) }
      }
      return origPrepare(sql)
    }) as any
    const assess = createSwingEntryAssessor(xMismatch.f.env, DAY, xMismatch.f.cfg.position.strongBreakoutMaxEntryChasePct,
      { entryDeadlineMs: at('13:20'), quoteMaxAgeMs: 90_000, secondWaitingDeadlineFill: true })
    xMismatch.f.ports.nowMs = at('13:20:05')
    const res = await withPaperExecutionScope(xMismatch.f.ports, () => assess({
      symbol: '2327', name: 'fix', signal: 'BUY', confidence: 0.7, ml_entry_price: 100, ml_stop_loss: 92,
      ml_target1: null, ml_target2: null, reason: 'fix', watch_points: ['l4_plan:' + xMismatch.id], debate_verdict: 'APPROVE', risk_pct: 0.01, kelly_pct: null,
    }, 101, { last: 101, quoteTime: new Date(at('13:20:05')).toISOString(), referencePrice: 100 } as any))
    assert.equal(res.result.assessment.action, 'defer')
    assert.equal(res.result.assessment.reason, 'or15_market_data_unavailable')
    assert.ok(String(res.result.barError).includes('swing_deadline_authorization_latch_mismatch'))
  } finally { xMismatch.f.close() }

  // 3) Kbars 5xx on 2327 while sibling 2330 is healthy -> 2327 buys 0, sibling 2330 still buys 1
  const xKbars = await createDeadlineRuntimeFixture({
    symbols: ['2327', '2330'],
    deadlineFill: true,
    kbarsDownSymbols: ['2327'],
    prevCloseBySymbol: { '2327': 100, '2330': 100 },
    orHighBySymbol: { '2327': 100, '2330': 100 },
    priceBySymbol: { '2327': 101, '2330': 101 },
    askBySymbol: { '2327': 101, '2330': 101 },
  })
  try {
    xKbars.f.ports.nowMs = at('13:20:05')
    await xKbars.run()
    assert.equal(xKbars.buys('2327').length, 0)
    assert.equal(xKbars.buys('2330').length, 1, JSON.stringify(xKbars.events('2330').map(e => [e.event_type, e.status, e.reason])))
  } finally { xKbars.f.close() }

  // 4) Orderbook 5xx on 2327 -> 0 orders
  const xBook = await createDeadlineRuntimeFixture({
    symbols: ['2327'], deadlineFill: true, bookDownSymbols: ['2327'],
  })
  try {
    xBook.f.ports.nowMs = at('13:20:05')
    await xBook.run()
    assert.equal(xBook.buys('2327').length, 0)
  } finally { xBook.f.close() }

  // 5) Missing daily plan review -> 0 orders
  const xNoPlan = await createDeadlineRuntimeFixture({
    symbols: ['2327'], deadlineFill: true, noPlanReview: true,
  })
  try {
    xNoPlan.f.ports.nowMs = at('13:20:05')
    await xNoPlan.run()
    assert.equal(xNoPlan.buys('2327').length, 0)
  } finally { xNoPlan.f.close() }
})

// ─── T-B8: Full-layer stack (4 E levels x P7 off/on x OPB conservative arm x NAV 947,405.68 x prices 26.15/161/1000) ─
test('T-B8: full-layer stack (4 E x P7 x OPB x NAV 947,405.68 x prices) enforces >=30k floor & validateOrder', async () => {
  const nav = 947_405.68
  const minPos = 30_000
  const greenE = 0.95
  const configuredSingleNameCap = 0.25
  const exposureLevels = [0.95, 0.68, 0.45, 0.20] // green, yellow, orange, red
  const p7Scales = [1.0, 0.3] // off, on
  const opbNameFractions = [1.0, 0.65] // base vs conservative OPB arm
  const prices = [26.15, 161, 1000]
  let checked = 0

  for (const E of exposureLevels) {
    for (const p7 of p7Scales) {
      for (const opbNameFrac of opbNameFractions) {
        const capPct = riskNameCap({
          configuredSingleNameCap,
          greenTargetExposure: greenE,
          totalExposure: E,
          halt: false,
          newBuyScale: p7,
          newBuyMinValue: { minPositionValue: minPos, nav },
        })
        // Red E=0.20 + P7=0.3 must floor at minPositionValue (30,000), never drop below 30k.
        if (E === 0.20 && p7 === 0.3) {
          assert.ok(capPct * nav >= minPos - 1e-6, `red+P7 cap must floor at 30k, got ${capPct * nav}`)
        }
        const planWeight = Math.min(capPct, (configuredSingleNameCap / greenE) * E * opbNameFrac)
        const rawBudget = Math.min(capPct * nav, Math.max(planWeight * nav, minPos))
        for (const price of prices) {
          const limitPrice = normalizeTwLimitPrice(price, 'buy')
          const toppedBudget = minOrderTopUpBudget({
            budget: rawBudget,
            minPositionValue: minPos,
            limitPrice,
            askPrice: limitPrice,
            headroom: nav * E,
          })
          const lot = entrySizingLot(toppedBudget, limitPrice, null)
          const minGate = entryMinPositionGate({
            txValue: lot.shares * limitPrice,
            minPositionValue: minPos,
            authorizedL4Partial: false,
            l4TargetContinuation: false,
            l4DailyPlanFirstWholeLot: !lot.isOddLot && Math.floor(toppedBudget / limitPrice) * limitPrice >= minPos,
            authorizedTotalValue: Math.floor(toppedBudget / limitPrice) * limitPrice,
          })
          if (minGate !== 'below_min') {
            assert.ok(lot.shares >= 1 && Number.isInteger(lot.shares))
            const authorizedVal = Math.floor(toppedBudget / limitPrice) * limitPrice
            assert.ok((minGate === 'authorized_total' ? authorizedVal : lot.shares * limitPrice) >= minPos,
              `E=${E} p7=${p7} opb=${opbNameFrac} px=${price} tx=${lot.shares * limitPrice} auth=${authorizedVal}`)
            const v = await validateOrder({
              symbol: '2327',
              side: 'buy',
              shares: lot.shares,
              limitPrice,
              refClose: limitPrice,
              avgVolume20d: 10_000_000,
              sizingAuthorization: { owner: 'sparse_allocator', authorizedValue: toppedBudget, portfolioValue: nav },
            }, RISK_CONFIG_FIXTURE)
            assert.equal(v.approved, true, `validateOrder rejected E=${E} p7=${p7} px=${price}: ${JSON.stringify(v.violations)}`)
          } else {
            assert.equal(minGate, 'below_min')
          }
          checked += 1
        }
      }
    }
  }
  assert.equal(checked, 48)

  // Verify validateOrder still blocks fat-finger / over-budget orders (Mutation 8 guard), both unit & end-to-end.
  const badOrder = await validateOrder({
    symbol: '2327', side: 'buy', shares: 1000, limitPrice: 120, refClose: 100, avgVolume20d: 10_000_000,
    sizingAuthorization: { owner: 'sparse_allocator', authorizedValue: 50_000, portfolioValue: nav },
  }, RISK_CONFIG_FIXTURE)
  assert.equal(badOrder.approved, false)

  // End-to-end: tiny 20d avg volume makes validateOrder G14 block a 13:20 deadline fill (proves validateOrder runs on deadline path).
  const xBlocked = await createDeadlineRuntimeFixture({
    symbols: ['2327'], deadlineFill: true, prevCloseBySymbol: { '2327': 100 }, orHighBySymbol: { '2327': 100 },
    priceBySymbol: { '2327': 101 }, askBySymbol: { '2327': 101 },
  })
  try {
    xBlocked.f.sqls.market.prepare('UPDATE stock_prices SET volume=10 WHERE stock_id=200').run()
    xBlocked.f.ports.nowMs = at('13:20:05')
    await xBlocked.run()
    assert.equal(xBlocked.buys('2327').length, 0, 'validateOrder G14 must block illiquid deadline fill')
    assert.ok(xBlocked.events('2327').some(e => e.reason === 'paper_order_risk_blocked'),
      JSON.stringify(xBlocked.events('2327').map(e => [e.event_type, e.status, e.reason])))
  } finally { xBlocked.f.close() }
})

// ─── T-B9: Interaction with A — B's latched deadline authorization feeds l4RotationGate preparedGross ────────────
test('T-B9: latched deadline authorization shares paper_second_breakout_state_v2 with l4RotationGate and raises preparedGross', async () => {
  const x = await createDeadlineRuntimeFixture({
    symbols: ['2327'],
    deadlineFill: true,
    prevCloseBySymbol: { '2327': 100 },
    orHighBySymbol: { '2327': 100 },
    priceBySymbol: { '2327': 101 },
    askBySymbol: { '2327': 101 },
  })
  try {
    const plan = {
      ...x.basePlan,
      execution_review: x.review,
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: {
          '3374': {
            mode: 'selected_ready_or_filled',
            reason: 'synthetic_sealed_rotation',
            credits: [{ symbol: '2327', credit_start: 0, credit_end: 100_000 }],
          },
        },
      },
    }
    const checkGate = (clock: string) => {
      x.f.ports.nowMs = at(clock)
      return withPaperExecutionScope(x.f.ports, () => checkL4RotationGate(x.f.env, {
        plan,
        symbol: '3374',
        reduceShares: 300,
        nav: 1_000_000,
        cfg: x.f.cfg,
        positions: [{ symbol: '3374', shares: 300, entry_date: PREV }],
        prices: new Map([['3374', 200], ['2327', 101]]),
        risk: {
          halt: false, maxPositionPct: x.f.cfg.circuit.maxPositionPct,
          buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8,
        } as any,
      })).then(r => r.result)
    }

    // Before 13:20 deadline latch exists: weak_waiting => preparedGross === 0, gate unsatisfied.
    const before = await checkGate('13:15:05')
    assert.equal(before.satisfied, false)
    assert.equal(before.evidence?.['2327']?.preparedGross ?? 0, 0)

    // At 13:20:05: B authorizes & latches deadlineAuthorization via shared assessor.
    x.f.ports.nowMs = at('13:20:05')
    const assess = createSwingEntryAssessor(x.f.env, DAY, x.f.cfg.position.strongBreakoutMaxEntryChasePct,
      { entryDeadlineMs: l4EntryDeadlineMs(DAY, x.f.cfg), quoteMaxAgeMs: executionQuoteMaxAgeMs(x.f.cfg).signal, secondWaitingDeadlineFill: true })
    const receipt = await withPaperExecutionScope(x.f.ports, () => assess({
      symbol: '2327', name: 'fix-2327', signal: 'BUY', confidence: 0.7, ml_entry_price: 100, ml_stop_loss: 92,
      ml_target1: null, ml_target2: null, reason: 'fix', watch_points: ['l4_plan:' + x.id], debate_verdict: 'APPROVE', risk_pct: 0.01, kelly_pct: null,
    }, 101, { last: 101, quoteTime: new Date(at('13:20:05')).toISOString(), referencePrice: 100 } as any))
    assert.equal(receipt.result.assessment.action, 'pass', JSON.stringify(receipt.result))
    assert.equal(receipt.result.assessment.recoveryPolicy, SECOND_WAITING_DEADLINE_POLICY)

    // At 13:20:15: l4RotationGate reads the same latch -> preparedGross >= 100,000 -> gate satisfied!
    const after = await checkGate('13:20:15')
    assert.ok((after.evidence?.['2327']?.preparedGross ?? 0) >= 100_000, JSON.stringify(after))
    assert.equal(after.satisfied, true)
  } finally { x.f.close() }
})
