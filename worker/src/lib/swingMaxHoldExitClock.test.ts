import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { pollIntradayStopLoss, resolveIntradaySellShadowPhase, runEODExit } from './paperExitTasks'
import { isPaperContinuousSession } from './paperContinuousExecution'
import { resolveTwEquitySessionPhase } from './twEquityMarketContract'
import { runEodExitUnderIntradayLease } from './eodExitLease'
import {
  DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK,
  SWING_POLICY_VERSION,
  assessSwingExit,
  closeSwingSession,
  effectivePendingExitNotBeforeMs,
  resolveSwingMaxHoldExitClock,
  swingExitRules,
  type SwingPositionState,
} from './paperSwingPolicy'
import { writeSwingState } from './paperSwingLifecycle'
import { swingExitEvaluator } from './paperSwingRuntime'
import { DEFAULT_TRADING_CONFIG, validateTradingConfig } from './tradingConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'
import type { CircuitBreakerState } from './riskTypes'

const CALM_RISK: CircuitBreakerState = {
  halt: false,
  maxPositionPct: 0.25,
  buyConfThreshold: 0.6,
  sellConfThreshold: 0.65,
  targetExposurePct: 1,
  deRiskExistingPositions: false,
  marketRiskLevel: 'green',
}

function buildWeekdayCalendar(startDate: string, count: number): string[] {
  const dates: string[] = []
  for (let ms = Date.parse(`${startDate}T00:00:00Z`); dates.length < count; ms += 86_400_000) {
    const d = new Date(ms)
    if (d.getUTCDay() !== 0 && d.getUTCDay() !== 6) dates.push(d.toISOString().slice(0, 10))
  }
  return dates
}

function makeQuote(nowMs: number, symbol: string, price: number, opts?: { partialTopLots?: number; emptyBids?: boolean; refPrice?: number }) {
  const time = new Date(nowMs).toISOString()
  const tick = price < 50 ? 0.05 : price < 100 ? 0.1 : 0.5
  const bidPrices = opts?.emptyBids
    ? []
    : opts?.partialTopLots != null
      ? [
          +(price - tick).toFixed(2),
          +(price - tick * 5).toFixed(2),
          +(price - tick * 6).toFixed(2),
          +(price - tick * 7).toFixed(2),
          +(price - tick * 8).toFixed(2),
        ]
      : [1, 2, 3, 4, 5].map((i) => +(price - i * tick).toFixed(2))
  const bidVolumes = opts?.emptyBids
    ? []
    : opts?.partialTopLots != null
      ? [opts.partialTopLots, 50, 50, 50, 50]
      : [500, 500, 500, 500, 500]
  const askPrices = [0, 1, 2, 3, 4].map((i) => +(price + i * tick).toFixed(2))
  const askVolumes = [500, 500, 500, 500, 500]
  return {
    symbol,
    status: 'ok',
    source_time: time,
    received_at: time,
    confirmed_at: time,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: 'board_lot',
    volume_unit: 'lots',
    last: price,
    price,
    open: price,
    high: +(price + tick).toFixed(2),
    low: +(price - tick).toFixed(2),
    reference_price: opts?.refPrice ?? price,
    total_volume: 100_000,
    bid: bidPrices[0] ?? null,
    ask: askPrices[0],
    bid_prices: bidPrices,
    ask_prices: askPrices,
    bid_volumes: bidVolumes,
    ask_volumes: askVolumes,
  }
}

function seedSwingFixture(opts: {
  dates: string[]
  nowMs: number
  shares?: number
  liveShadow?: boolean
  swingMaxHoldExitClock?: any
  pendingExit?: SwingPositionState['pendingExit']
  seedHistory?: boolean
}) {
  const f = l4NativeFixture()
  const entryDate = opts.dates[0]
  const lastDate = opts.dates[opts.dates.length - 1]
  const prevDate = opts.dates[opts.dates.length - 2]
  f.ports.nowMs = opts.nowMs
  f.cfg.exit.swingHardStopPct = -0.1
  f.cfg.exit.swingMaxHoldSessions = opts.dates.length - 1
  if (opts.swingMaxHoldExitClock !== undefined) {
    ;(f.cfg.exit as any).swingMaxHoldExitClock = opts.swingMaxHoldExitClock
  }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
    order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValue: 1_000_000 },
  }))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, computed_at: `${prevDate}T15:00:00+08:00` }))
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: prevDate, computedAt: `${prevDate}T14:00:00Z` })))
  f.kvs.set('risk:quality:latest', JSON.stringify(fixtureQuality(prevDate, 10)))
  f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${lastDate}T08:30:00+08:00`)
  f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
    date: lastDate, ok: true, checked_at: `${lastDate}T08:30:00+08:00`, sources: { twse: 'ok', tpex: 'ok' },
  }))
  ;(f.env as any).SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.sqls.core.exec(`
    INSERT OR IGNORE INTO stocks (id, symbol, name, market, listing_market) VALUES
      (1, '0050', 'ETF', 'TWSE', 'TWSE'),
      (2, '2330', 'TSMC', 'TWSE', 'TWSE');
  `)
  if (opts.seedHistory !== false) {
    for (const d of opts.dates.slice(0, -1)) {
      f.sqls.market.prepare(
        'INSERT OR IGNORE INTO stock_prices (stock_id, date, open, high, low, close, volume) VALUES (1, ?, 100, 101, 99, 100, 50000), (2, ?, 100, 101, 99, 100, 50000)',
      ).run(d, d)
    }
  }
  const swingState: SwingPositionState = {
    policy: SWING_POLICY_VERSION,
    entryDate,
    entryPrice: 100,
    entryOrLow: 95,
    ...(opts.pendingExit ? { pendingExit: opts.pendingExit } : {}),
  }
  const rules = swingExitRules(f.cfg)
  const lifecycle = writeSwingState({ version: 'canonical_trade_lifecycle_v1' }, swingState, rules)
  const shares = opts.shares ?? 2000
  f.sqls.paper.prepare('UPDATE paper_accounts SET cash=200000, initial_cash=400000 WHERE id=1').run()
  f.sqls.paper.prepare(`
    INSERT INTO paper_positions (
      account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
      tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
    ) VALUES (1, '2330', 'TSMC', ?, 100, 100, ?, 90, 90, 105, 2, 130, 150, 0, ?, ?)
  `).run(shares, entryDate, shares, lifecycle)

  const shadowPackets: any[] = []
  if (opts.liveShadow) {
    ;(f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_GUARD_ENABLED = '0'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper-parity-v1'
    ;(f.env as any).LIVE_EXECUTION_HMAC_SECRET = 'test-hmac-secret'
    ;(f.env as any).ML_CONTROLLER_URL = 'https://gateway.test'
    ;(f.env as any).ML_CONTROLLER_SECRET = 'test-controller-secret'
  }
  return { f, shadowPackets, lastDate, prevDate, entryDate, lifecycle }
}

test('Card #1013 §H unit: swingMaxHoldExitClock default 13:15, valid 13:00..13:24, out-of-range fallback + alert, deploy-day 13:24 compat', () => {
  // Omitted from DEFAULT_TRADING_CONFIG to preserve Paper grant config identity
  assert.equal('swingMaxHoldExitClock' in DEFAULT_TRADING_CONFIG.exit, false)
  assert.equal(resolveSwingMaxHoldExitClock(DEFAULT_TRADING_CONFIG.exit).clock, DEFAULT_SWING_MAX_HOLD_EXIT_CLOCK)
  assert.equal(resolveSwingMaxHoldExitClock(DEFAULT_TRADING_CONFIG.exit).fallback, false)

  // Valid bounds
  assert.equal(resolveSwingMaxHoldExitClock({ swingMaxHoldExitClock: '13:00' }).clock, '13:00')
  assert.equal(resolveSwingMaxHoldExitClock({ swingMaxHoldExitClock: '13:15' }).clock, '13:15')
  assert.equal(resolveSwingMaxHoldExitClock({ swingMaxHoldExitClock: '13:24' }).clock, '13:24')

  // Out-of-range / invalid values fall back to 13:15 with warning AND never fail validateTradingConfig
  for (const bad of ['12:59', '13:25', '13:30', '14:00', '9:15', 'invalid', 1315, null]) {
    const r = resolveSwingMaxHoldExitClock({ swingMaxHoldExitClock: bad })
    assert.equal(r.clock, '13:15', `bad=${String(bad)} must fall back to 13:15`)
    assert.equal(r.fallback, true)
    assert.ok(r.warning && r.warning.includes('13:00..13:24'))

    const cfg = structuredClone(DEFAULT_TRADING_CONFIG)
    cfg.exit.swingHardStopPct = -0.1
    cfg.exit.swingMaxHoldSessions = 10
    ;(cfg.exit as any).swingMaxHoldExitClock = bad
    assert.equal(validateTradingConfig(cfg).length, 0, 'out-of-range swingMaxHoldExitClock must warn+fallback, never block config load')
  }

  // Both closeSwingSession (:269) and assessSwingExit (:290) use the single config knob; 13:25 cutoff stays fixed
  const cal = buildWeekdayCalendar('2026-10-01', 11)
  const last = cal[10]
  const state: SwingPositionState = { policy: SWING_POLICY_VERSION, entryDate: cal[0], entryPrice: 100, entryOrLow: 95 }
  const rulesDefault = swingExitRules({ exit: { swingHardStopPct: -0.1, swingMaxHoldSessions: 10 } })
  const closed = closeSwingSession(state, {
    date: last, close: 102, observedAtMs: Date.parse(`${last}T13:30:00+08:00`), nextSession: '2026-10-16', calendar: cal,
  }, rulesDefault)
  assert.equal(closed.pendingExit?.notBeforeMs, Date.parse(`${last}T13:15:00+08:00`))
  assert.equal(assessSwingExit(state, { date: last, nowMs: Date.parse(`${last}T13:14:59+08:00`), price: 102, calendar: cal }, rulesDefault).action, 'hold')
  assert.equal(assessSwingExit(state, { date: last, nowMs: Date.parse(`${last}T13:15:00+08:00`), price: 102, calendar: cal }, rulesDefault).reason, 'swing_20_sessions')
  assert.equal(assessSwingExit(state, { date: last, nowMs: Date.parse(`${last}T13:25:00+08:00`), price: 102, calendar: cal }, rulesDefault).action, 'hold')

  // Custom clock 13:10
  const rules1310 = swingExitRules({ exit: { swingHardStopPct: -0.1, swingMaxHoldSessions: 10, swingMaxHoldExitClock: '13:10' } })
  assert.equal(assessSwingExit(state, { date: last, nowMs: Date.parse(`${last}T13:09:59+08:00`), price: 102, calendar: cal }, rules1310).action, 'hold')
  assert.equal(assessSwingExit(state, { date: last, nowMs: Date.parse(`${last}T13:10:00+08:00`), price: 102, calendar: cal }, rules1310).reason, 'swing_20_sessions')

  // Deploy-day compatibility: persisted pendingExit.notBeforeMs = 13:24 sells at 13:15 (not 13:14) even with calendar: []
  const legacyPending: SwingPositionState = {
    ...state,
    pendingExit: { reason: 'swing_20_sessions', notBeforeMs: Date.parse(`${last}T13:24:00+08:00`) },
  }
  assert.equal(effectivePendingExitNotBeforeMs(legacyPending.pendingExit!, rulesDefault), Date.parse(`${last}T13:15:00+08:00`))
  assert.equal(assessSwingExit(legacyPending, { date: last, nowMs: Date.parse(`${last}T13:14:59+08:00`), price: 102, calendar: cal }, rulesDefault).action, 'hold')
  assert.equal(assessSwingExit(legacyPending, { date: last, nowMs: Date.parse(`${last}T13:15:00+08:00`), price: 102, calendar: [] }, rulesDefault).reason, 'swing_20_sessions')

  // Hard stop still triggers at 09:05 (untouched by max-hold exit clock!)
  assert.equal(assessSwingExit(state, { date: last, nowMs: Date.parse(`${last}T09:05:00+08:00`), price: 89, calendar: [] }, rulesDefault).reason, 'swing_hard_stop_8')
})

test('Card #1013 §H integration (paper + live shadow): 13:14 hold, 13:15 sell, 13:15 no quote -> 13:16 sell, partial fill retry, 13:20 EOD collision, 13:25 stop, deploy-day 13:24 compat, out-of-range alert', async () => {
  const dates = buildWeekdayCalendar('2026-10-01', 11) // age 10 on last date
  const last = dates[10]

  for (const liveShadow of [false, true]) {
    // ── Case 1: 13:14 does NOT sell; 13:15 with no quote -> 13:16 sells once; 13:17 does NOT re-sell ──
    {
      let currentNow = Date.parse(`${last}T13:14:00+08:00`)
      let hasQuote = true
      const { f, shadowPackets } = seedSwingFixture({ dates, nowMs: currentNow, liveShadow })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          if (!hasQuote) return Response.json({ data: {} })
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(currentNow, s, 102)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(currentNow, m[2], 102) })
          return new Response('not_found', { status: 404 })
        }

        // 13:14 -> hold
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        assert.equal((f.sqls.paper.prepare("SELECT id FROM paper_orders WHERE side='sell'").all() as any[]).length, 0)

        // 13:15 no quote -> 0 sells
        currentNow = Date.parse(`${last}T13:15:00+08:00`)
        f.ports.nowMs = currentNow
        hasQuote = false
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        assert.equal((f.sqls.paper.prepare("SELECT id FROM paper_orders WHERE side='sell'").all() as any[]).length, 0)

        // 13:16 quote arrives -> sells full 2000 once
        currentNow = Date.parse(`${last}T13:16:00+08:00`)
        f.ports.nowMs = currentNow
        hasQuote = true
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: 13:16 must fill after 13:15 missing quote`)
        assert.equal(sells[0].symbol, '2330')
        assert.equal(sells[0].shares, 2000)

        // 13:17 poll -> already sold, never re-sells
        currentNow = Date.parse(`${last}T13:17:00+08:00`)
        f.ports.nowMs = currentNow
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        assert.equal((f.sqls.paper.prepare("SELECT id FROM paper_orders WHERE side='sell'").all() as any[]).length, 1)
        if (liveShadow) {
          const shadowEvents = f.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE event_type='live_execution_shadow'").all()
          assert.equal(shadowPackets.length, 1, `shadowEvents=${JSON.stringify(shadowEvents)}`)
        }
      } finally {
        f.close()
      }
    }

    // ── Case 2: 13:15 partial fill (1000/2000) -> 13:16 fills remaining 1000 -> never re-sells ──
    {
      let currentNow = Date.parse(`${last}T13:15:00+08:00`)
      let partial = true
      const { f, shadowPackets } = seedSwingFixture({ dates, nowMs: currentNow, liveShadow })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          const q = (sym: string) => makeQuote(currentNow, sym, 102, partial ? { partialTopLots: 1 } : undefined)
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, q(s)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: q(m[2]) })
          return new Response('not_found', { status: 404 })
        }

        // 13:15 fills 1000 of 2000
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        const r1 = f.sqls.paper.prepare("SELECT shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.deepEqual(r1.map((r) => r.shares), [1000])

        // 13:16 fills remaining 1000
        currentNow = Date.parse(`${last}T13:16:00+08:00`)
        f.ports.nowMs = currentNow
        partial = false
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        const r2 = f.sqls.paper.prepare("SELECT shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.deepEqual(r2.map((r) => r.shares), [1000, 1000])
        assert.equal((f.sqls.paper.prepare('SELECT shares FROM paper_positions WHERE symbol=?').all('2330') as any[]).length, 0)
        if (liveShadow) assert.equal(shadowPackets.length, 2)
      } finally {
        f.close()
      }
    }

    // ── Case 3: 13:20 EOD exit collision (pollIntradayStopLoss + runEodExitUnderIntradayLease) sells at most once ──
    {
      const t1320 = Date.parse(`${last}T13:20:00+08:00`)
      const { f } = seedSwingFixture({ dates, nowMs: t1320, liveShadow })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(t1320, s, 102)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(t1320, m[2], 102) })
          return new Response('not_found', { status: 404 })
        }

        // Run intraday poll and EOD exit concurrently under the production intraday lease at 13:20
        await withPaperExecutionScope(f.ports, async () => {
          await pollIntradayStopLoss(f.env, CALM_RISK)
          await runEodExitUnderIntradayLease(f.env, () => runEODExit(f.env))
        })
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: 13:20 intraday + EOD collision must sell 2330 at most once`)
        assert.equal(sells[0].shares, 2000)
      } finally {
        f.close()
      }
    }

    // ── Case 4: 13:25 stops selling (closing auction cutoff unchanged) ──
    {
      const t1325 = Date.parse(`${last}T13:25:00+08:00`)
      const { f } = seedSwingFixture({ dates, nowMs: t1325, liveShadow })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(t1325, s, 102)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(t1325, m[2], 102) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        assert.equal((f.sqls.paper.prepare("SELECT id FROM paper_orders WHERE side='sell'").all() as any[]).length, 0)
      } finally {
        f.close()
      }
    }

    // ── Case 5: Deploy-day compat — persisted pendingExit.notBeforeMs = 13:24 sells at 13:15 (even without history!) ──
    {
      const t1315 = Date.parse(`${last}T13:15:00+08:00`)
      const { f, shadowPackets } = seedSwingFixture({
        dates,
        nowMs: t1315,
        liveShadow,
        seedHistory: false, // proves calendar:[] fast path in paperSwingRuntime also honors 13:15!
        pendingExit: { reason: 'swing_20_sessions', notBeforeMs: Date.parse(`${last}T13:24:00+08:00`) },
      })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(t1315, s, 102)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(t1315, m[2], 102) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: deploy-day pendingExit=13:24 must sell at 13:15`)
        assert.equal(sells[0].symbol, '2330')
        assert.equal(sells[0].shares, 2000)
        if (liveShadow) {
          const shadowEvents = f.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE event_type='live_execution_shadow'").all()
          assert.equal(shadowPackets.length, 1, `shadowEvents=${JSON.stringify(shadowEvents)}`)
        }
      } finally {
        f.close()
      }
    }
  }

  // ── Case 6: Out-of-range swingMaxHoldExitClock in KV falls back to 13:15 + emits warning & ops system_log alert ──
  {
    const t1315 = Date.parse(`${last}T13:15:00+08:00`)
    const { f, lifecycle } = seedSwingFixture({ dates, nowMs: t1315, swingMaxHoldExitClock: '13:30' })
    const warnings: string[] = []
    const origWarn = console.warn
    console.warn = (...args: any[]) => warnings.push(args.map(String).join(' '))
    try {
      const pos = { symbol: '2330', trade_lifecycle_json: lifecycle }
      const decision = (await withPaperExecutionScope(f.ports, () => swingExitEvaluator(f.env, [pos], last, f.cfg)(pos, 102))).result
      assert.equal(decision?.action, 'full_sell')
      assert.equal(decision?.reason, 'swing_20_sessions')
      assert.ok(warnings.some((w) => w.includes('swingMaxHoldExitClock') && w.includes('13:15')), 'must warn on out-of-range clock')
      const logs = f.sqls.ops.prepare("SELECT level, cron_name, message FROM system_logs WHERE cron_name='swing-exit'").all() as any[]
      assert.ok(logs.length >= 1, 'must write ops system_logs alert on out-of-range clock')
    } finally {
      console.warn = origWarn
      f.close()
    }
  }
})

test('Card #1013 §H + SA #2 boundary: 13:00–13:24 classifies live shadow as continuous while 13:25 stays close_window (closing auction)', async () => {
  const dates = buildWeekdayCalendar('2026-10-01', 11)
  const last = dates[10]

  // 1) Pure phase classification boundary: 13:00..13:24:59.999 -> 'continuous'; 13:25:00..13:30:00 -> 'close_window'
  const t1300 = Date.parse(`${last}T13:00:00.000+08:00`)
  const t1324 = Date.parse(`${last}T13:24:00.000+08:00`)
  const t1324LastMs = Date.parse(`${last}T13:24:59.999+08:00`)
  const t1325 = Date.parse(`${last}T13:25:00.000+08:00`)
  const t1329 = Date.parse(`${last}T13:29:59.000+08:00`)
  const t1330 = Date.parse(`${last}T13:30:00.000+08:00`)

  for (const [label, ts] of [['13:00:00', t1300], ['13:24:00', t1324], ['13:24:59.999', t1324LastMs]] as const) {
    assert.equal(resolveTwEquitySessionPhase(new Date(ts)), 'close_window', `${label} raw TW phase is close_window`)
    assert.equal(isPaperContinuousSession(ts), true, `${label} is still inside TWSE continuous session`)
    assert.equal(resolveIntradaySellShadowPhase(ts), 'continuous', `${label} must classify live shadow as continuous`)
  }
  for (const [label, ts] of [['13:25:00', t1325], ['13:29:59', t1329], ['13:30:00', t1330]] as const) {
    assert.equal(resolveTwEquitySessionPhase(new Date(ts)), 'close_window', `${label} raw TW phase is close_window`)
    assert.equal(isPaperContinuousSession(ts), false, `${label} is in closing auction (outside continuous session)`)
    assert.equal(resolveIntradaySellShadowPhase(ts), 'close_window', `${label} must stay close_window for live shadow`)
  }

  // 2) Live-shadow integration at 13:24 vs 13:25 for BOTH max-hold exit AND hard-stop exit
  const shortDates = dates.slice(6) // 5 dates (age 4 < maxHoldSessions=10) so hard_stop never conflates with max-hold
  for (const scenario of [
    { name: 'max_hold', fixtureDates: dates, price: 102, refPrice: 100, expectedReason: 'swing_20_sessions' },
    { name: 'hard_stop', fixtureDates: shortDates, price: 89, refPrice: 95, expectedReason: 'swing_hard_stop' },
  ] as const) {
    // At 13:24:00 -> executes sell AND relays live shadow packet with market_phase='continuous' & market_session_open=true
    {
      const { f, shadowPackets } = seedSwingFixture({ dates: scenario.fixtureDates, nowMs: t1324, liveShadow: true })
      if (scenario.name === 'hard_stop') {
        f.cfg.exit.swingMaxHoldSessions = 10
        f.kvs.set('trading:config', JSON.stringify(f.cfg))
      }
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          const q = (s: string) => makeQuote(t1324, s, scenario.price, { refPrice: scenario.refPrice })
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, q(s)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: q(m[2]) })
          return new Response('not_found', { status: 404 })
        }
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares, note FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `${scenario.name} at 13:24 must execute sell`)
        assert.ok(String(sells[0].note).includes(scenario.expectedReason), `${scenario.name}: expected note to contain ${scenario.expectedReason}`)
        assert.equal(shadowPackets.length, 1, `${scenario.name} at 13:24 must relay live shadow packet`)
        assert.equal(shadowPackets[0]?.packet?.controls?.market_phase, 'continuous', `${scenario.name} at 13:24 shadow must be continuous`)
        assert.equal(shadowPackets[0]?.packet?.controls?.market_session_open, true, `${scenario.name} at 13:24 shadow must have market_session_open=true`)
      } finally {
        f.close()
      }
    }

    // At 13:25:00 -> closing auction cutoff: 0 sells and 0 shadow packets relayed (even for hard stop!)
    {
      const { f, shadowPackets } = seedSwingFixture({ dates: scenario.fixtureDates, nowMs: t1325, liveShadow: true })
      if (scenario.name === 'hard_stop') {
        f.cfg.exit.swingMaxHoldSessions = 10
        f.kvs.set('trading:config', JSON.stringify(f.cfg))
      }
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2330']
          const q = (s: string) => makeQuote(t1325, s, scenario.price, { refPrice: scenario.refPrice })
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, q(s)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: q(m[2]) })
          return new Response('not_found', { status: 404 })
        }
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, CALM_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 0, `${scenario.name} at 13:25 must NOT sell in closing auction`)
        assert.equal(shadowPackets.length, 0, `${scenario.name} at 13:25 must NOT relay continuous live shadow packet`)
      } finally {
        f.close()
      }
    }
  }
})
