import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { evaluatePortfolioExitRisk, pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { persistPendingBuyActiveState } from './pendingBuyStore'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { putIntradayPrice } from './paperIntradayPriceCache'
import { createFrozenFlowRouting } from './pgNativeRouting'
import { fiveSlotHoldingWeaknessScore } from './fiveSlotCapitalAllocator'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { HALTED_HOLDING_NO_ORDER_EVENT_REASON } from './haltedHoldings'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'
import type { CircuitBreakerState } from './riskTypes'

const EXECUTION_ROUTING = createFrozenFlowRouting({ execution: 'd1' })
const TRADE_DATE = '2026-09-14'
const PREV_TRADE_DATE = '2026-09-11'

const BASE_RISK: CircuitBreakerState = {
  halt: false,
  maxPositionPct: 0.25,
  buyConfThreshold: 0.6,
  sellConfThreshold: 0.65,
  targetExposurePct: 0.8,
  deRiskExistingPositions: false,
}

const RED_RISK: CircuitBreakerState = {
  ...BASE_RISK,
  targetExposurePct: 0.4,
  deRiskExistingPositions: true,
  marketRiskLevel: 'red',
}

function makeBrokerQuote(nowMs: number, symbol: string, price: number, lotType: 'board_lot' | 'odd_lot' = 'board_lot') {
  const time = new Date(nowMs).toISOString()
  const tick = price < 50 ? 0.05 : price < 100 ? 0.1 : 0.5
  const odd = lotType === 'odd_lot'
  return {
    symbol,
    status: 'ok',
    source_time: time,
    received_at: time,
    confirmed_at: time,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: lotType,
    volume_unit: odd ? 'shares' : 'lots',
    last: price,
    price,
    open: price,
    high: +(price + 5 * tick).toFixed(2),
    low: +(price - 5 * tick).toFixed(2),
    reference_price: price,
    total_volume: 100_000,
    bid: +(price - tick).toFixed(2),
    ask: price,
    bid_prices: [1, 2, 3, 4, 5].map((i) => +(price - i * tick).toFixed(2)),
    ask_prices: [0, 1, 2, 3, 4].map((i) => +(price + i * tick).toFixed(2)),
    bid_volumes: odd ? [5000, 5000, 5000, 5000, 5000] : [500, 500, 500, 500, 500],
    ask_volumes: odd ? [5000, 5000, 5000, 5000, 5000] : [500, 500, 500, 500, 500],
  }
}

interface ScenarioOpts {
  px: Record<string, number>
  shares?: Record<string, number>
  missing?: string[]
  cash?: number
  nowIso?: string
  risk?: CircuitBreakerState
  prevClose?: Record<string, number>
  intradayCache?: Record<string, { price: number; quoteTime?: string | null; updatedAt?: string }>
  p9Row?: { peakNav: number; lastNav: number; halted: 0 | 1 }
  haltedSymbol?: { symbol: string; lastClose: number; lastCloseDate?: string; haltStartDate?: string }
  eodMarketRiskLevel?: 'green' | 'red'
  seedStops?: Record<string, number>
}

function setupScenario(opts: ScenarioOpts) {
  const f = l4NativeFixture()
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.ports.nowMs = Date.parse(opts.nowIso ?? `${TRADE_DATE}T10:50:00+08:00`)
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    portfolio: {
      ...RISK_CONFIG_FIXTURE.portfolio,
      intradayDrawdownHalt: 0.05,
      redTargetExposure: 0.4,
      regimeConfirmSessions: 1,
    },
  }))

  const missingSet = new Set(opts.missing ?? [])
  const livePriceOf = (symbol: string) => (missingSet.has(symbol) ? undefined : opts.px[symbol])

  f.ports.fetchFrozen = async (input: any, init?: any) => {
    const url = String(input)
    const parsedBody = init?.body ? JSON.parse(String(init.body)) : {}
    const req: string[] = parsedBody.symbols ?? []
    const lotType: 'board_lot' | 'odd_lot' = (parsedBody.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot'))
      ? 'odd_lot'
      : 'board_lot'
    const live = req.filter((s) => livePriceOf(s) != null)
    if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
      return Response.json({
        data: Object.fromEntries(live.map((s) => [s, makeBrokerQuote(f.ports.nowMs, s, livePriceOf(s)!, lotType)])),
      })
    }
    const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
    if (m && livePriceOf(m[2]) != null) {
      return Response.json({ data: makeBrokerQuote(f.ports.nowMs, m[2], livePriceOf(m[2])!, lotType) })
    }
    return new Response('not_found', { status: 404 })
  }

  const syms = Object.keys(opts.px)
  let stockId = 1
  const stockIdMap = new Map<string, number>()
  for (const s of syms) {
    const id = stockId++
    stockIdMap.set(s, id)
    f.sqls.core.prepare('INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(?,?,?,?,?)')
      .run(id, s, s, 'TWSE', 'TWSE')
    const sh = opts.shares?.[s] ?? 2000
    const stop = opts.seedStops?.[s] ?? 1
    f.sqls.paper.prepare(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price)
       VALUES(1,?,?,?,?,?,'${PREV_TRADE_DATE}',?,?,?,999,9999)`,
    ).run(s, s, sh, opts.px[s], opts.px[s], stop, stop, opts.px[s])
  }

  f.sqls.paper.prepare('UPDATE paper_accounts SET cash=? WHERE id=1').run(opts.cash ?? 50_000)

  if (opts.prevClose) {
    for (const [s, close] of Object.entries(opts.prevClose)) {
      const id = stockIdMap.get(s)
      if (id != null) {
        f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)')
          .run(id, PREV_TRADE_DATE, close, close, close, close, 50_000)
      }
    }
  }

  if (opts.p9Row) {
    f.sqls.paper.prepare(
      `INSERT INTO paper_intraday_nav_risk_v1(account_id,trade_date,peak_nav,last_nav,halted,updated_at)
       VALUES(1,?,?,?,?,?)`,
    ).run(TRADE_DATE, opts.p9Row.peakNav, opts.p9Row.lastNav, opts.p9Row.halted, `${TRADE_DATE}T02:00:00Z`)
  }

  if (opts.haltedSymbol) {
    const h = opts.haltedSymbol
    const hId = stockIdMap.get(h.symbol)!
    const closeDate = h.lastCloseDate ?? '2026-09-10'
    const haltStart = h.haltStartDate ?? PREV_TRADE_DATE
    f.sqls.market.prepare('INSERT OR REPLACE INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)')
      .run(hId, closeDate, h.lastClose, h.lastClose, h.lastClose, h.lastClose, 50_000)
    f.sqls.market.prepare(
      `INSERT INTO canonical_trading_restrictions
        (symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
       VALUES(?, 'halted', 'LISTED', ?, NULL, 'official.twse_halt', ?, 'halted', 'https://twse.example', '{}', 1)`,
    ).run(h.symbol, haltStart, TRADE_DATE)
    const checkedAt = `${TRADE_DATE}T00:30:00Z`
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedAt)
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      trade_date: TRADE_DATE,
      status: 'success',
      checked_at: checkedAt,
      source_dates: { 'official.twse_halt': TRADE_DATE, 'official.tpex_halt': TRADE_DATE },
      source_failed_at: {},
    }))
    f.kvs.set(`market:corporate_actions:v1:${TRADE_DATE}`, JSON.stringify({
      schema_version: 'paper-corporate-source-v1',
      session_date: TRADE_DATE,
      observed_at: checkedAt,
      source_checksum: '0'.repeat(64),
      covered_symbols: syms,
      actions: [],
      suspensions: [],
      blockers: {},
      tax_basis: 'gross_before_personal_tax',
    }))
  }

  if (opts.eodMarketRiskLevel) {
    const isRed = opts.eodMarketRiskLevel === 'red'
    const score = isRed ? 78 : 10
    const stressInputs = isRed
      ? {
          date: PREV_TRADE_DATE, vix: 40, twiiClose: 30000, twiiVol20: 40, twiiBias: -10,
          foreignConsecutiveSell: 10, foreignNet5d: -500, marginRatio: 4.5, adlTrend: 'down', bullAlignmentPct: 10,
        }
      : {
          date: PREV_TRADE_DATE, vix: 14, twiiClose: 30000, twiiVol20: 12, twiiBias: 2,
          foreignConsecutiveSell: 0, foreignNet5d: 100, marginRatio: 1.5, adlTrend: 'up', bullAlignmentPct: 75,
        }
    f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
      .run('art-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))
    const q = fixtureQuality(PREV_TRADE_DATE, score, 30000, 30000, undefined, stressInputs)
    f.sqls.core.prepare(
      'INSERT OR REPLACE INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)',
    ).run(PREV_TRADE_DATE, q.schema_version, q.status, score, score, q.json, q.checksum, `${PREV_TRADE_DATE}T14:00:00Z`)
    f.sqls.core.prepare(
      'INSERT OR REPLACE INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,?,?)',
    ).run(PREV_TRADE_DATE, score, opts.eodMarketRiskLevel)
    f.sqls.market.prepare(
      'INSERT OR REPLACE INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,?,?)',
    ).run(PREV_TRADE_DATE, isRed ? 0.25 : 0.65, isRed ? 15 : 65)
    f.sqls.market.prepare(
      `INSERT OR REPLACE INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
       VALUES(?,'market-regime-factor-packet-v1',?,?,'[]','{}','{}','{}','{}','{}',?)`,
    ).run(PREV_TRADE_DATE, score, opts.eodMarketRiskLevel, `${PREV_TRADE_DATE}T14:00:00Z`)
    const regimeState = buildMarketRegimeState({ label: isRed ? 'bear_market' : 'bull_market', runDate: PREV_TRADE_DATE, computedAt: `${PREV_TRADE_DATE}T14:00:00Z` })
    regimeState.regime_evidence.hmm_provenance = fixtureProvenance(PREV_TRADE_DATE, q.checksum)
    f.kvs.set('market_regime_state', JSON.stringify(regimeState))
    f.sqls.paper.prepare(
      'INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,?,?,0,0)',
    ).run(PREV_TRADE_DATE, opts.cash ?? 50_000, 440_000, (opts.cash ?? 50_000) + 440_000)
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      recent_accuracy_30d: 0.6,
      computed_at: `${PREV_TRADE_DATE}T14:40:00+08:00`,
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    const cfgObj = JSON.parse(f.kvs.get('trading:config')!)
    cfgObj.circuit = {
      ...(cfgObj.circuit ?? {}),
      positionScales: { highVol: 0.7, severeHighVol: 0.6, momentumZone: { RED: 0.5, YELLOW: 0.8 } },
    }
    f.kvs.set('trading:config', JSON.stringify(cfgObj))
    f.sqls.core.prepare(
      `INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy)
       VALUES(1,?,?,?,1,50,'fixture','HOLD',0.5,0,1,1)`,
    ).run(syms[0], syms[0], PREV_TRADE_DATE)
  }

  const seedIntradayCache = async () => {
    if (!opts.intradayCache) return
    for (const [symbol, entry] of Object.entries(opts.intradayCache)) {
      await putIntradayPrice(f.env.KV, symbol, entry.price, undefined, {
        source: 'shioaji',
        quoteTime: entry.quoteTime === undefined ? `${TRADE_DATE}T09:30:00+08:00` : entry.quoteTime,
        updatedAt: entry.updatedAt ?? `${TRADE_DATE}T01:30:00Z`,
      })
    }
  }

  return {
    f,
    seedIntradayCache,
    sells: () => f.sqls.paper.prepare("SELECT symbol, shares, price, note FROM paper_orders WHERE side='sell' ORDER BY id").all() as Array<{ symbol: string; shares: number; price: number; note: string }>,
    p9Rows: () => f.sqls.paper.prepare('SELECT trade_date, peak_nav, last_nav, halted FROM paper_intraday_nav_risk_v1').all() as Array<{ trade_date: string; peak_nav: number; last_nav: number; halted: number }>,
    events: () => f.sqls.paper.prepare('SELECT symbol, side, event_type, status, reason, detail_json, source FROM paper_execution_events ORDER BY id').all() as Array<{ symbol: string | null; side: string | null; event_type: string; status: string; reason: string; detail_json: string | null; source: string | null }>,
    audits: () => f.sqls.execution.prepare('SELECT trigger_event, decision, halt, risk_state_json FROM risk_audit_log ORDER BY id').all() as Array<{ trigger_event: string; decision: string; halt: number; risk_state_json: string }>,
  }
}

test('CR 1007-g8 scenarios (red_all_quoted, red_one_missing, p9latched_all_quoted, p9latched_one_missing) + next-round retry', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }

  // 1) red_all_quoted
  {
    const s = setupScenario({ px, risk: RED_RISK })
    try {
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
      assert.equal(res.status, 'ok')
      assert.deepEqual(res.missing_symbols, [])
      const sells = s.sells()
      assert.ok(sells.length >= 1, 'red_all_quoted must de-risk quoted holdings')
      assert.ok(!sells[0].note.includes('substitute_prices='), 'all-quoted must not emit substitute_prices tag')
    } finally { s.f.close() }
  }

  // 2) red_one_missing (2206 missing live quote, has today intraday_last = 40)
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      risk: RED_RISK,
      intradayCache: { '2206': { price: 40 } },
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
      assert.equal(res.status, 'partial')
      assert.equal(res.quoted, 2)
      assert.deepEqual(res.missing_symbols, ['2206'])

      const sells = s.sells()
      assert.ok(sells.length >= 1, 'red_one_missing MUST de-risk quoted holdings instead of selling 0')
      assert.ok(sells.every((o) => o.symbol !== '2206'), 'missing-quote 2206 must NOT be sold this round')
      assert.ok(sells.some((o) => o.note.includes('substitute_prices=2206:intraday_last@40')), `note must record substitute source: ${sells[0]?.note}`)

      const missingAlert = s.events().filter((e) => e.symbol === '2206' && e.reason === 'holding_authoritative_market_data_unavailable')
      assert.equal(missingAlert.length, 1, 'E.7: missing-quote alert must be preserved')

      const auditEvents = s.events().filter((e) => e.reason === 'derisk_evaluated_with_substitute_prices')
      assert.equal(auditEvents.length, 1)
      assert.deepEqual(JSON.parse(auditEvents[0].detail_json!).substitute_prices[0].source, 'intraday_last')

      const riskAudits = s.audits()
      assert.equal(riskAudits.length, 1)
      const riskState = JSON.parse(riskAudits[0].risk_state_json)
      assert.equal(riskState.valuationSubstitutes[0].symbol, '2206')
      assert.equal(riskState.valuationSubstitutes[0].source, 'intraday_last')
    } finally { s.f.close() }
  }

  // 3) p9latched_all_quoted (NAV bounced above 95% of peak, P9 latched earlier today)
  {
    const s = setupScenario({
      px,
      cash: 550_000, // NAV = 550k + 440k = 990k (only 1% below 1M peak — NAV bounced!)
      risk: BASE_RISK,
      p9Row: { peakNav: 1_000_000, lastNav: 900_000, halted: 1 },
    })
    try {
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))).result
      assert.equal(res.status, 'ok')
      const sells = s.sells()
      assert.deepEqual(sells.map((o) => [o.symbol, o.shares]).sort(), [['2206', 2000], ['2330', 2000], ['2454', 2000]])
      assert.equal(s.p9Rows()[0].halted, 1)
    } finally { s.f.close() }
  }

  // 4) p9latched_one_missing (exact 1007-g8 setup: 2206 has NO intraday_last AND NO prev_close, AND NAV bounced!)
  //    Plus next round when 2206 quote arrives -> 2206 MUST also be liquidated!
  {
    const s = setupScenario({
      px,
      cash: 550_000,
      missing: ['2206'],
      risk: BASE_RISK,
      p9Row: { peakNav: 1_000_000, lastNav: 900_000, halted: 1 },
    })
    try {
      const r1 = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))).result
      assert.equal(r1.status, 'partial')
      assert.deepEqual(r1.missing_symbols, ['2206'])
      const sells1 = s.sells()
      assert.deepEqual(
        sells1.map((o) => [o.symbol, o.shares]).sort(),
        [['2330', 2000], ['2454', 2000]],
        'E.5: latched P9 MUST liquidate all quoted holdings even if 1 missing holding lacks prev_close and NAV bounced',
      )
      // Must NOT corrupt paper_intraday_nav_risk_v1 last_nav with a 0-valued 2206
      assert.equal(s.p9Rows()[0].last_nav, 900_000)
      assert.equal(s.p9Rows()[0].halted, 1)

      // Next round: 2206 quote arrives at 45 (NAV bounced even higher!) -> P9 latch MUST still liquidate 2206!
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:55:00+08:00`)
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const req: string[] = init?.body ? (JSON.parse(String(init.body)).symbols ?? []) : []
        if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
          return Response.json({
            data: Object.fromEntries(req.map((sym) => [sym, makeBrokerQuote(s.f.ports.nowMs, sym, 45)])),
          })
        }
        const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
        if (m) return Response.json({ data: makeBrokerQuote(s.f.ports.nowMs, m[2], 45) })
        return new Response('not_found', { status: 404 })
      }
      const r2 = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))).result
      assert.equal(r2.status, 'ok')
      assert.deepEqual(r2.missing_symbols, [])
      const sells2 = s.sells()
      assert.deepEqual(
        sells2.map((o) => [o.symbol, o.shares]).sort(),
        [['2206', 2000], ['2330', 2000], ['2454', 2000]],
        'E.2/E.5: once missing holding receives live quote on next round, latched P9 liquidates it until cleared',
      )
    } finally { s.f.close() }
  }
})

test('E.1 fallback priority: today intraday_last > prev_close > missing evidence; rejects yesterday KV cache and 0 price', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }

  // A) Both today intraday_last (45) and prev_close (38) exist -> MUST pick intraday_last (45)
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      risk: RED_RISK,
      prevClose: { '2206': 38 },
      intradayCache: { '2206': { price: 45, quoteTime: `${TRADE_DATE}T09:45:00+08:00` } },
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))
      const p9 = s.p9Rows()[0]
      assert.equal(p9.last_nav, 50_000 + 2000 * 100 + 2000 * 80 + 2000 * 45, 'must value 2206 using today intraday_last=45')
      const riskState = JSON.parse(s.audits()[0].risk_state_json)
      assert.equal(riskState.valuationSubstitutes[0].source, 'intraday_last')
      assert.equal(riskState.valuationSubstitutes[0].price, 45)
    } finally { s.f.close() }
  }

  // B) Only prev_close (38) exists (no intraday cache) -> MUST pick prev_close (38)
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      risk: RED_RISK,
      prevClose: { '2206': 38 },
      p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
    })
    try {
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
      assert.equal(res.status, 'partial')
      const p9 = s.p9Rows()[0]
      assert.equal(p9.last_nav, 50_000 + 2000 * 100 + 2000 * 80 + 2000 * 38, 'must value 2206 using prev_close=38')
      assert.ok(s.sells().length >= 1 && s.sells().every((o) => o.symbol !== '2206'))
      const riskState = JSON.parse(s.audits()[0].risk_state_json)
      assert.equal(riskState.valuationSubstitutes[0].source, 'prev_close')
      assert.equal(riskState.valuationSubstitutes[0].price, 38)
      assert.equal(riskState.valuationSubstitutes[0].priceDate, PREV_TRADE_DATE)
    } finally { s.f.close() }
  }

  // C) Stale yesterday intraday cache (quote_time on 2026-09-11) -> MUST reject as intraday_last and fall back to prev_close (38)
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      risk: RED_RISK,
      prevClose: { '2206': 38 },
      p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
      intradayCache: {
        '2206': {
          price: 49,
          quoteTime: `${PREV_TRADE_DATE}T13:20:00+08:00`,
          updatedAt: `${PREV_TRADE_DATE}T05:20:00Z`,
        },
      },
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))
      const p9 = s.p9Rows()[0]
      assert.equal(p9.last_nav, 50_000 + 2000 * 100 + 2000 * 80 + 2000 * 38, 'yesterday KV cache must NOT be treated as today intraday_last')
      const riskState = JSON.parse(s.audits()[0].risk_state_json)
      assert.equal(riskState.valuationSubstitutes[0].source, 'prev_close')
    } finally { s.f.close() }
  }

  // D) Neither intraday_last nor prev_close exists under red lamp (P9 NOT latched) -> missing valuation evidence!
  //    MUST NOT fabricate 0 or limit-down; de-risk defers cleanly, P9 does NOT run, missing-quote alert fires,
  //    while individual hard stop-loss on quoted holding STILL executes!
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      risk: RED_RISK,
      seedStops: { '2330': 105 }, // 2330 live price 100 <= initial_stop 105 -> individual hard stop!
    })
    try {
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
      assert.equal(res.status, 'partial')
      assert.deepEqual(res.missing_symbols, ['2206'])
      assert.equal(s.p9Rows().length, 0, 'missing valuation evidence must NOT fabricate 0/limit-down NAV for P9')
      const sells = s.sells()
      assert.deepEqual(sells.map((o) => [o.symbol, o.shares]), [['2330', 2000]], 'individual hard stop on 2330 still executes while red-lamp de-risk defers on 2454')
      assert.ok(!sells[0].note.includes('PortfolioRisk'), '2330 sell must be individual stop, not PortfolioRisk')
      assert.equal(
        s.events().filter((e) => e.symbol === '2206' && e.reason === 'holding_authoritative_market_data_unavailable').length,
        1,
      )
    } finally { s.f.close() }
  }
})

test('E.3 & E.4: never values at 0/limit-down (no false P9), AND real P9 trigger this round with substitute price logs symbol & source', async () => {
  // E.3: peak_nav = 500,000, cash = 50,000.
  // True NAV with 2206 @ prev_close=40: 50k + 200k + 160k + 80k = 490k (drawdown 2% < 5% -> NO P9!).
  // If 2206 were valued at 0 (NAV=410k, dd=18%) or limit-down 36 (NAV=482k, dd=3.6% or with lower peak), it would distort NAV.
  // Set peak_nav = 506,000 -> true dd = (506k - 490k)/506k = 3.16% (<5%, safe), whereas limit-down 36 gives 482k (dd=4.74%) and 0 gives 410k (dd=18.97% -> FALSE P9!).
  // Even tighter: peak_nav = 508,000 -> true NAV 490k (dd=3.54% < 5% safe), limit-down 36 -> 482k (dd=5.12% -> FALSE P9!).
  {
    const s = setupScenario({
      px: { '2330': 100, '2206': 40, '2454': 80 },
      missing: ['2206'],
      cash: 50_000,
      risk: BASE_RISK,
      prevClose: { '2206': 40 },
      p9Row: { peakNav: 508_000, lastNav: 508_000, halted: 0 },
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      const p9 = s.p9Rows()[0]
      assert.equal(p9.last_nav, 490_000, 'must value 2206 at prev_close=40, NEVER limit-down 36 or 0')
      assert.equal(p9.halted, 0, 'E.3: must NOT falsely trigger P9 via limit-down or 0 valuation')
      assert.equal(s.sells().length, 0)
    } finally { s.f.close() }
  }

  // E.4: Real P9 triggers THIS round with 2206 valued at prev_close=40!
  // 2330 dropped to 85 (170k), 2454 dropped to 70 (140k), 2206 @ prev_close 40 (80k), cash 50k -> NAV = 440k vs peak 500k (dd = 12% >= 5% -> P9 triggers!).
  {
    const s = setupScenario({
      px: { '2330': 85, '2206': 40, '2454': 70 },
      missing: ['2206'],
      cash: 50_000,
      risk: BASE_RISK,
      prevClose: { '2206': 40 },
      p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
    })
    try {
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))).result
      assert.equal(res.status, 'partial')
      const p9 = s.p9Rows()[0]
      assert.equal(p9.last_nav, 440_000)
      assert.equal(p9.halted, 1, 'E.4: P9 MUST trigger this round using substitute price for 2206')

      const sells = s.sells()
      assert.deepEqual(
        sells.map((o) => [o.symbol, o.shares]).sort(),
        [['2330', 2000], ['2454', 2000]],
        'P9 must liquidate quoted holdings and leave missing-quote 2206 unsold',
      )
      assert.ok(sells.every((o) => o.note.includes('owner=p9_intraday_drawdown') && o.note.includes('substitute_prices=2206:prev_close@40')))

      const subEvents = s.events().filter((e) => e.reason === 'p9_evaluated_with_substitute_prices')
      assert.equal(subEvents.length, 1, 'E.4: must record explicit substitute valuation event when P9 triggers')
      const detail = JSON.parse(subEvents[0].detail_json!)
      assert.equal(detail.p9_triggered, true)
      assert.equal(detail.p9_newly_triggered, true)
      assert.equal(detail.substitute_prices[0].symbol, '2206')
      assert.equal(detail.substitute_prices[0].source, 'prev_close')
      assert.equal(detail.substitute_prices[0].price, 40)

      const riskState = JSON.parse(s.audits()[0].risk_state_json)
      assert.equal(riskState.valuationSubstitutes[0].symbol, '2206')
      assert.equal(riskState.valuationSubstitutes[0].source, 'prev_close')
      assert.ok(riskState.evidenceNotes.some((n: string) => n.includes('substitute_valuation:2206=prev_close@40')))
    } finally { s.f.close() }
  }
})

test('E.9: confirmed halted holding + missing-quote holding together (3 holdings: 1 live, 1 halted, 1 missing quote)', async () => {
  // 2330: live @ 100 (2000 sh = 200k)
  // 2454: confirmed halted (2000 sh @ last_close 80 = 160k) -> locked + halted_holding_no_order
  // 2206: missing live quote, prev_close = 40 (2000 sh = 80k) -> locked + holding_authoritative_market_data_unavailable
  // cash = 50k -> NAV = 490k, positionsValue = 440k, lockedValue = 240k (2454 + 2206)
  // Red target 40% = 196k -> effectiveTarget = max(196k, 240k) = 240k -> excess = 200k -> MUST sell ALL 2000 sh of 2330!
  const s = setupScenario({
    px: { '2330': 100, '2206': 40, '2454': 80 },
    missing: ['2206', '2454'],
    cash: 50_000,
    risk: RED_RISK,
    prevClose: { '2206': 40 },
    haltedSymbol: { symbol: '2454', lastClose: 80 },
  })
  try {
    const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
    assert.equal(res.status, 'partial')
    assert.equal(res.quoted, 1)
    assert.deepEqual(res.missing_symbols, ['2206'], 'confirmed halted 2454 is not a missing quote; 2206 is')

    const sells = s.sells()
    assert.deepEqual(sells.map((o) => [o.symbol, o.shares]), [['2330', 2000]], 'must de-risk 2330 while locking both halted 2454 and missing-quote 2206')

    const haltedEvents2454 = s.events().filter((e) => e.symbol === '2454' && e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    const haltedEvents2206 = s.events().filter((e) => e.symbol === '2206' && e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    const missingEvents2206 = s.events().filter((e) => e.symbol === '2206' && e.reason === 'holding_authoritative_market_data_unavailable')
    assert.equal(haltedEvents2454.length, 1, 'confirmed halted 2454 must emit halted_holding_no_order')
    assert.equal(haltedEvents2206.length, 0, 'missing-quote 2206 must NOT emit halted_holding_no_order')
    assert.equal(missingEvents2206.length, 1, 'missing-quote 2206 must emit missing-quote alert')
  } finally { s.f.close() }
})

test('E.8: runEODExit shares unified helper (red lamp with missing quote, latched P9 with missing quote, and missing evidence)', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }

  // A) EOD red lamp + 2206 missing quote (valued via prev_close=40) -> sells quoted holdings, throws coverage incomplete for 2206
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      nowIso: `${TRADE_DATE}T13:20:00+08:00`,
      prevClose: { '2206': 40 },
      eodMarketRiskLevel: 'red',
    })
    try {
      await assert.rejects(
        withPaperExecutionScope(s.f.ports, () => runEODExit(s.f.env)),
        /paper_eod_quote_coverage_incomplete:2206$/,
      )
      const sells = s.sells()
      assert.ok(sells.length >= 1, 'EOD red lamp must de-risk quoted holdings even when 2206 lacks quote')
      assert.ok(sells.every((o) => o.symbol !== '2206'), '2206 must stay unsold')
      assert.ok(sells.some((o) => o.note.includes('substitute_prices=2206:prev_close@40')))
      const audit = s.audits().at(-1)!
      assert.equal(audit.trigger_event, 'eod_exit')
      assert.equal(audit.decision, 'adjusted')
      assert.equal(JSON.parse(audit.risk_state_json).valuationSubstitutes[0].source, 'prev_close')
    } finally { s.f.close() }
  }

  // B) EOD green market risk, BUT P9 latched earlier today + 2206 missing quote -> EOD MUST read readP9IntradayHalt and liquidate 2330 & 2454!
  {
    const s = setupScenario({
      px,
      cash: 550_000, // NAV bounced
      missing: ['2206'],
      nowIso: `${TRADE_DATE}T13:20:00+08:00`,
      intradayCache: { '2206': { price: 40, quoteTime: `${TRADE_DATE}T11:00:00+08:00` } },
      p9Row: { peakNav: 1_000_000, lastNav: 900_000, halted: 1 },
      eodMarketRiskLevel: 'green',
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      await assert.rejects(
        withPaperExecutionScope(s.f.ports, () => runEODExit(s.f.env)),
        /paper_eod_quote_coverage_incomplete:2206$/,
      )
      const sells = s.sells()
      assert.deepEqual(
        sells.map((o) => [o.symbol, o.shares]).sort(),
        [['2330', 2000], ['2454', 2000]],
        'E.5/E.8: runEODExit MUST read readP9IntradayHalt and liquidate quoted holdings under latched P9',
      )
      assert.ok(sells.every((o) => o.note.includes('owner=p9_intraday_drawdown') && o.note.includes('substitute_prices=2206:intraday_last@40')))
    } finally { s.f.close() }
  }

  // C) EOD red lamp + 2206 missing both intraday_last & prev_close -> deferred (no de-risk sells) + throws coverage incomplete
  {
    const s = setupScenario({
      px,
      missing: ['2206'],
      nowIso: `${TRADE_DATE}T13:20:00+08:00`,
      eodMarketRiskLevel: 'red',
    })
    try {
      await assert.rejects(
        withPaperExecutionScope(s.f.ports, () => runEODExit(s.f.env)),
        /paper_eod_quote_coverage_incomplete:2206$/,
      )
      assert.equal(s.sells().length, 0, 'missing valuation evidence under EOD red lamp must defer de-risk')
      assert.equal(s.audits().at(-1)!.decision, 'deferred')
    } finally { s.f.close() }
  }
})

test('E.6: ALL holdings lacking quotes preserves halt + alert in both intraday and EOD (even if KV cache / prev_close / latched P9 exist)', async () => {
  const px = { '2330': 100, '2206': 40 }

  // Intraday: all holdings missing live quotes (red lamp)
  {
    const s = setupScenario({
      px,
      missing: ['2330', '2206'],
      risk: RED_RISK,
      prevClose: { '2330': 100, '2206': 40 },
      intradayCache: { '2330': { price: 100 }, '2206': { price: 40 } },
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
      assert.deepEqual(res, { status: 'partial', positions: 2, quoted: 0, missing_symbols: ['2206', '2330'] })
      assert.equal(s.sells().length, 0)
      assert.equal(s.p9Rows().length, 0, 'E.6: all-missing must not write P9 row from substitute prices')
      const alerts = s.events().filter((e) => e.reason === 'holding_authoritative_market_data_unavailable').map((e) => e.symbol).sort()
      assert.deepEqual(alerts, ['2206', '2330'])
    } finally { s.f.close() }
  }

  // Intraday: all holdings missing live quotes EVEN WHEN P9 already latched
  {
    const s = setupScenario({
      px,
      missing: ['2330', '2206'],
      risk: BASE_RISK,
      prevClose: { '2330': 100, '2206': 40 },
      intradayCache: { '2330': { price: 100 }, '2206': { price: 40 } },
      p9Row: { peakNav: 1_000_000, lastNav: 900_000, halted: 1 },
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))).result
      assert.deepEqual(res, { status: 'partial', positions: 2, quoted: 0, missing_symbols: ['2206', '2330'] })
      assert.equal(s.sells().length, 0)
      assert.equal(s.p9Rows()[0].last_nav, 900_000)
    } finally { s.f.close() }
  }

  // EOD: all holdings missing live quotes -> deferred + throws coverage incomplete
  {
    const s = setupScenario({
      px,
      missing: ['2330', '2206'],
      nowIso: `${TRADE_DATE}T13:20:00+08:00`,
      prevClose: { '2330': 100, '2206': 40 },
      intradayCache: { '2330': { price: 100 }, '2206': { price: 40 } },
      eodMarketRiskLevel: 'red',
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      await assert.rejects(
        withPaperExecutionScope(s.f.ports, () => runEODExit(s.f.env)),
        /paper_eod_quote_coverage_incomplete:2206,2330$/,
      )
      assert.equal(s.sells().length, 0)
      assert.equal(s.audits().at(-1)!.decision, 'deferred')
    } finally { s.f.close() }
  }
})

test('E.9 parity: all holdings with live quotes produce bit-for-bit identical plan, orders, and audit state to main baseline', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }
  const s = setupScenario({ px, cash: 50_000, risk: RED_RISK })
  try {
    const positions = s.f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE account_id=1').all() as any[]
    const expectedPlan = buildPortfolioDeRiskPlan({
      totalPortfolio: 50_000 + 2000 * 100 + 2000 * 40 + 2000 * 80,
      targetExposure: 0.4,
      minTradeValue: s.f.cfg.position.minPositionValue,
      holdings: positions.map((p) => ({
        symbol: String(p.symbol),
        shares: Number(p.shares),
        price: px[p.symbol as keyof typeof px],
        weakness: fiveSlotHoldingWeaknessScore({
          symbol: String(p.symbol),
          shares: Number(p.shares),
          avgCost: Number(p.avg_cost),
          lastPrice: px[p.symbol as keyof typeof px],
          initialStop: Number(p.initial_stop),
          trailingStop: Number(p.trailing_stop),
          highestSinceEntry: Number(p.highest_since_entry),
          tp1Hit: Boolean(p.tp1_hit),
        }),
      })),
    })

    // Direct unified helper parity check (intraday & eod produce identical deRiskPlan and zero substitutes)
    const quoteMap = new Map(Object.entries(px).map(([sym, price]) => [sym, {
      last: price, open: price, high: price, low: price, referencePrice: price,
      bid: price - 0.1, ask: price, source: 'shioaji' as const,
    }]))
    const evalEod = (await withPaperExecutionScope(s.f.ports, () => evaluatePortfolioExitRisk(s.f.env, {
      mode: 'eod',
      sessionDate: TRADE_DATE,
      positions,
      quoteMap,
      cfg: s.f.cfg,
      baseRisk: RED_RISK,
      prevTradingDay: PREV_TRADE_DATE,
      executionRouting: EXECUTION_ROUTING,
    }))).result
    assert.deepEqual(evalEod.deRiskPlan, expectedPlan, 'EOD unified helper plan must match baseline bit-for-bit')
    assert.deepEqual(evalEod.substituteValuations, [])
    assert.deepEqual(evalEod.missingValuationSymbols, [])
    assert.equal(evalEod.effectivePortfolioRisk.valuationSubstitutes, undefined)
    // No active L4 plan in this fixture: Card #1013 A.3 records that the weakness order was used.
    assert.deepEqual(evalEod.effectivePortfolioRisk.evidenceNotes, ['derisk_ordering:weakness_fallback'])

    // Full pollIntradayStopLoss parity check
    const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
    assert.deepEqual(res, { status: 'ok', positions: 3, quoted: 3, missing_symbols: [] })
    const sells = s.sells()
    const soldMap = Object.fromEntries(sells.map((o) => [o.symbol, o.shares]))
    assert.deepEqual(soldMap, expectedPlan.reductions, 'sold shares must match baseline buildPortfolioDeRiskPlan bit-for-bit')
    for (const o of sells) {
      assert.ok(
        o.note.includes(`current=${(expectedPlan.currentExposure * 100).toFixed(1)}% target=40.0% owner=canonical_market_risk_runtime_v1`),
        `exact baseline reason preserved: ${o.note}`,
      )
      assert.ok(!o.note.includes('substitute_prices=') && !o.note.includes('unvalued_locked='))
    }
    assert.equal(s.events().filter((e) => e.event_type === 'snapshot_audit').length, 0, 'zero extra audit events when all quotes live')
    const intradayAudit = s.audits().find((a) => a.trigger_event === 'intraday_exit')!
    const parsedState = JSON.parse(intradayAudit.risk_state_json)
    assert.equal(parsedState.valuationSubstitutes, undefined)
    assert.deepEqual(parsedState.evidenceNotes, ['derisk_ordering:weakness_fallback'])
  } finally { s.f.close() }
})

test('E.3: a prev_close round never seeds or raises the P9 peak, so an overnight gap is not an intraday drawdown', async () => {
  const live = (s: ReturnType<typeof setupScenario>, px: Record<string, number>, iso: string) => {
    s.f.ports.nowMs = Date.parse(iso)
    s.f.ports.fetchFrozen = async (input: any, init?: any) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
      if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
        return Response.json({ data: Object.fromEntries((body.symbols ?? []).map((x: string) => [x, makeBrokerQuote(s.f.ports.nowMs, x, px[x], lot)])) })
      }
      const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
      return m ? Response.json({ data: makeBrokerQuote(s.f.ports.nowMs, m[2], px[m[2]], lot) }) : new Response('x', { status: 404 })
    }
  }
  const opened = { '2330': 99.5, '2206': 36, '2454': 72 }
  // No peak yet: 09:01 has one live quote, 09:03 the other two open 10% below the previous close.
  // seeded peak: a committed peak of 480k must not be raised to 490k by the prev_close marks either.
  for (const p9Row of [undefined, { peakNav: 480_000, lastNav: 480_000, halted: 0 as const }]) {
    const s = setupScenario({
      px: { '2330': 100, '2206': 40, '2454': 80 },
      missing: ['2206', '2454'],
      cash: 50_000,
      nowIso: `${TRADE_DATE}T09:01:00+08:00`,
      risk: BASE_RISK,
      prevClose: { '2206': 40, '2454': 80 },
      p9Row,
    })
    try {
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0]?.peak_nav, p9Row?.peakNav)
      live(s, opened, `${TRADE_DATE}T09:03:00+08:00`)
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].peak_nav, p9Row?.peakNav ?? 465_000)
      assert.equal(s.p9Rows()[0].halted, 0)
      assert.ok(s.sells().every((o) => !o.note.includes('PortfolioRisk')), 'no account liquidation on an overnight gap')
    } finally { s.f.close() }
  }
})

test('E.9: a latched P9 with every quote live records one P9 reason, as before Card #1017', async () => {
  const s = setupScenario({
    px: { '2330': 100, '2206': 40, '2454': 80 },
    cash: 550_000,
    risk: BASE_RISK,
    p9Row: { peakNav: 1_000_000, lastNav: 900_000, halted: 1 },
  })
  try {
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    const state = JSON.parse(s.audits()[0].risk_state_json)
    assert.deepEqual(state.haltReasons, [`[P9] P9 intraday drawdown halt latched for ${TRADE_DATE}: 1.00%`])
    assert.equal(state.reason, `P9 intraday drawdown halt latched for ${TRADE_DATE}: 1.00%`)
  } finally { s.f.close() }
})

test('unified helper: other-day cache, dead connection lock, and no L4 NAV from substitute prices', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }
  const evaluate = async (opts: Partial<ScenarioOpts>, dead: string[] = []) => {
    const s = setupScenario({ px, risk: RED_RISK, prevClose: { '2206': 38 }, ...opts })
    try {
      await withPaperExecutionScope(s.f.ports, () => s.seedIntradayCache())
      const quoteMap = new Map(Object.entries(px).filter(([sym]) => !(opts.missing ?? []).includes(sym)).map(([sym, price]) => [sym, {
        last: price, source: 'shioaji' as const, ...(dead.includes(sym) ? { connectionAlive: false } : {}),
      }]))
      return (await withPaperExecutionScope(s.f.ports, () => evaluatePortfolioExitRisk(s.f.env, {
        mode: 'intraday', sessionDate: TRADE_DATE, quoteMap, cfg: s.f.cfg, baseRisk: RED_RISK,
        executionRouting: EXECUTION_ROUTING,
        positions: s.f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE account_id=1').all() as any[],
      }))).result
    } finally { s.f.close() }
  }
  // 14h50m old: inside the cache lifetime, but not today's trade.
  const otherDay = await evaluate({ missing: ['2206'],
    intradayCache: { '2206': { price: 49, quoteTime: '2026-09-13T20:00:00+08:00', updatedAt: '2026-09-13T12:00:00Z' } } })
  assert.deepEqual(otherDay.substituteValuations.map((v) => [v.source, v.price]), [['prev_close', 38]])
  assert.equal(otherDay.l4CurrentNav, null, 'L4 targets are never sized on a substitute NAV')

  const dead = await evaluate({}, ['2206'])
  assert.deepEqual(dead.missingQuotePositions.map((p) => p.symbol), ['2206'])
  assert.ok(dead.deRiskPlan?.required && dead.deRiskPlan.reductions['2206'] === undefined, 'a dead-connection holding is not sold this round')

  const live = await evaluate({})
  assert.ok(live.deRiskPlan!.reductions['2206'] > 0, 'control: with a live quote the weakest holding is reduced')
  assert.equal(live.l4CurrentNav, 490_000)
})

test('SA 12/28 entry-side P9 peak guard: prev_close fallback on entry never seeds or raises peak, continues buy flow, and all-quoted entry writes exact main peak', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }
  const opened = { '2330': 99.5, '2206': 36, '2454': 72 }

  const setupEntryScenario = async (opts: {
    missing?: string[]
    p9Row?: { peakNav: number; lastNav: number; halted: 0 | 1 }
    livePx?: Record<string, number>
  }) => {
    const s = setupScenario({
      px: opts.livePx ?? px,
      missing: opts.missing,
      cash: 50_000,
      nowIso: `${TRADE_DATE}T09:01:00+08:00`,
      prevClose: { '2330': 100, '2206': 40, '2454': 80 },
      eodMarketRiskLevel: 'green',
      p9Row: opts.p9Row,
    })
    // Seed pending buy symbol 2317 (not currently held) with a live quote and fresh corporate/restriction metadata.
    s.f.sqls.core.prepare('INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(99,?,?,?,?)')
      .run('2317', '2317', 'TWSE', 'TWSE')
    s.f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(99,?,?,?,?,?,?)')
      .run(PREV_TRADE_DATE, 100, 100, 100, 100, 50_000)
    const checkedAt = `${TRADE_DATE}T00:30:00Z`
    s.f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedAt)
    s.f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      trade_date: TRADE_DATE,
      status: 'success',
      checked_at: checkedAt,
      source_dates: { 'official.twse_halt': TRADE_DATE, 'official.tpex_halt': TRADE_DATE },
      source_failed_at: {},
    }))
    s.f.kvs.set(`market:corporate_actions:v1:${TRADE_DATE}`, JSON.stringify({
      schema_version: 'paper-corporate-source-v1',
      session_date: TRADE_DATE,
      observed_at: checkedAt,
      source_checksum: '0'.repeat(64),
      covered_symbols: ['2330', '2206', '2454', '2317'],
      actions: [],
      suspensions: [],
      blockers: {},
      tax_basis: 'gross_before_personal_tax',
    }))
    const origFetch = s.f.ports.fetchFrozen
    const missingSet = new Set(opts.missing ?? [])
    const priceTable: Record<string, number> = { ...(opts.livePx ?? px), '2317': 100 }
    s.f.ports.fetchFrozen = async (input: any, init?: any) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      const req: string[] = body.symbols ?? []
      const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
      if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
        const live = req.filter((sym) => !missingSet.has(sym) && priceTable[sym] != null)
        return Response.json({
          data: Object.fromEntries(live.map((sym) => [sym, makeBrokerQuote(s.f.ports.nowMs, sym, priceTable[sym], lot)])),
        })
      }
      const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
      if (m && !missingSet.has(m[2]) && priceTable[m[2]] != null) {
        return Response.json({ data: makeBrokerQuote(s.f.ports.nowMs, m[2], priceTable[m[2]], lot) })
      }
      return origFetch(input, init)
    }
    await withPaperExecutionScope(s.f.ports, () => persistPendingBuyActiveState(s.f.env, TRADE_DATE, [{
      symbol: '2317',
      name: '2317',
      signal: 'BUY',
      confidence: 0.85,
      score: 80,
      ml_entry_price: 100,
      ml_stop_loss: 92,
      ml_target1: 115,
      ml_target2: 125,
      atr14: 2,
      reason: 'fixture',
      watch_points: JSON.stringify({ entry_low: 99, entry_high: 101 }),
    } as any]))
    return s
  }

  // (a) Entry runs first at 09:01 (2 holdings 2206/2454 use prev_close fallback, 2330 quoted) ->
  //     exit runs next at 09:03 (those 2 gap down 10%, 2330 drops 0.5%) -> P9 does NOT trigger and 2330 is NOT sold!
  //     Also verify both no-peak-yet AND pre-existing committed peak (480k): entry never seeds or raises peak,
  //     and never turns into p9_state_unavailable halt!
  for (const p9Row of [undefined, { peakNav: 480_000, lastNav: 480_000, halted: 0 as const }]) {
    const s = await setupEntryScenario({ missing: ['2206', '2454'], p9Row })
    try {
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.equal(
        s.p9Rows()[0]?.peak_nav,
        p9Row?.peakNav,
        'entry with prev_close fallback must never seed or raise P9 peak',
      )
      assert.equal(
        s.events().filter((e) => e.reason === 'p9_state_unavailable' || e.reason === 'p9_intraday_drawdown_halt').length,
        0,
        'entry with no peak yet (or NAV above existing peak) must NOT halt buy as P9 unavailable',
      )

      // 09:03: all 3 holdings now have live quotes (2206/2454 gap down -10%, 2330 -0.5%).
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T09:03:00+08:00`)
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
          return Response.json({
            data: Object.fromEntries((body.symbols ?? []).filter((x: string) => opened[x as keyof typeof opened] != null)
              .map((x: string) => [x, makeBrokerQuote(s.f.ports.nowMs, x, opened[x as keyof typeof opened], lot)])),
          })
        }
        const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
        const price = m ? opened[m[2] as keyof typeof opened] : undefined
        return m && price != null ? Response.json({ data: makeBrokerQuote(s.f.ports.nowMs, m[2], price, lot) }) : new Response('x', { status: 404 })
      }
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].peak_nav, p9Row?.peakNav ?? 465_000)
      assert.equal(s.p9Rows()[0].halted, 0, 'P9 must NOT trigger on overnight gap after entry ran with prev_close')
      assert.ok(s.sells().every((o) => o.symbol !== '2330'), '3rd holding (2330, -0.5%) must NOT be sold')
    } finally { s.f.close() }
  }

  // (a2-1) Card #1023: when prev_close fallback makes apparent drawdown >= 5% (485k vs 520k peak = 6.73%),
  //        but missing holdings' daily upper-bound (2206 limitUp=44 -> 88k, 2454 limitUp=88 -> 176k -> proofNav=509k,
  //        dd=2.12% < 5%) does NOT prove drawdown >= 5%, entry MUST defer P9 new trigger (halted stays 0, last_nav
  //        not polluted) and emit `p9_new_trigger_deferred_prev_close` audit!
  {
    const s = await setupEntryScenario({
      missing: ['2206', '2454'],
      p9Row: { peakNav: 520_000, lastNav: 520_000, halted: 0 },
    })
    try {
      let holdingFetchCount = 0
      const baseFetch = s.f.ports.fetchFrozen
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url) && req.includes('2330')) {
          holdingFetchCount++
          const px2330 = holdingFetchCount >= 2 ? 97.5 : 105
          return Response.json({ data: { '2330': makeBrokerQuote(s.f.ports.nowMs, '2330', px2330, lot) } })
        }
        return baseFetch(input, init)
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.ok(holdingFetchCount >= 2, 'must have executed both exit and entry holding quote fetches')
      assert.equal(s.p9Rows()[0].peak_nav, 520_000, 'peak must stay at 520k')
      assert.equal(s.p9Rows()[0].last_nav, 500_000, 'deferred entry must NOT overwrite last_nav with unconfirmed prev_close breach')
      assert.equal(s.p9Rows()[0].halted, 0, 'Card #1023: entry P9 must NOT newly trigger when upper-bound NAV (509k) is within 5% of peak')
      const deferredEvents = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
      assert.equal(deferredEvents.length, 1, 'deferred entry P9 must emit snapshot_audit record')
    } finally { s.f.close() }
  }

  // (a2-2) Card #1023 counter: when ONLY 2206 is missing (prev_close=40, limitUp=44 -> 88k) and remaining live
  //        holdings ALONE prove drawdown >= 5% even at 2206 limitUp (2330=98 -> 196k, 2454=77 -> 154k, cash=50k:
  //        currentNav=480k [-2.04% vs yday 490k so P8 passes], proofNav=488k vs peak 520k -> dd=6.15% >= 5%),
  //        entry P9 STILL triggers immediately!
  {
    const s = await setupEntryScenario({
      missing: ['2206'],
      p9Row: { peakNav: 520_000, lastNav: 520_000, halted: 0 },
    })
    try {
      let holdingFetchCount = 0
      const baseFetch = s.f.ports.fetchFrozen
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url) && req.includes('2330')) {
          holdingFetchCount++
          const livePx: Record<string, number> = holdingFetchCount >= 2
            ? { '2330': 98, '2454': 77 }
            : { '2330': 103, '2454': 82 }
          return Response.json({
            data: Object.fromEntries(req.filter((sym) => livePx[sym] != null)
              .map((sym) => [sym, makeBrokerQuote(s.f.ports.nowMs, sym, livePx[sym], lot)])),
          })
        }
        return baseFetch(input, init)
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.ok(holdingFetchCount >= 2, 'must have executed both exit and entry holding quote fetches')
      assert.equal(s.p9Rows()[0].peak_nav, 520_000, 'peak must stay at 520k')
      assert.equal(s.p9Rows()[0].last_nav, 480_000, 'entry must evaluate NAV=480k with 2330=98, 2454=77, 2206=prev_close@40')
      assert.equal(s.p9Rows()[0].halted, 1, 'entry P9 must trigger when upper-bound NAV (488k) still proves drawdown >= 5%')
      assert.ok(
        s.events().some((e) => e.side === 'buy' && e.reason === 'p9_intraday_drawdown_halt'),
        'pending buy must be halted with p9_intraday_drawdown_halt by entry-side checkP9IntradayDrawdown',
      )
    } finally { s.f.close() }
  }

  // (b) When ALL holdings have live quotes, entry itself writes the EXACT same intraday peak as main!
  //     During exit poll 2330=100 (NAV=490k), during entry poll 2330=105 (NAV=500k) -> entry raises peak to 500,000!
  {
    const s = await setupEntryScenario({ missing: [] })
    try {
      let holdingFetchCount = 0
      const baseFetch = s.f.ports.fetchFrozen
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url) && req.includes('2330')) {
          holdingFetchCount++
          const livePx: Record<string, number> = { '2330': holdingFetchCount >= 2 ? 105 : 100, '2206': 40, '2454': 80 }
          return Response.json({
            data: Object.fromEntries(req.filter((sym) => livePx[sym] != null)
              .map((sym) => [sym, makeBrokerQuote(s.f.ports.nowMs, sym, livePx[sym], lot)])),
          })
        }
        return baseFetch(input, init)
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.ok(holdingFetchCount >= 2, 'must have executed both exit and entry holding quote fetches')
      assert.equal(s.p9Rows().length, 1, 'all-quoted entry must write P9 row')
      assert.equal(s.p9Rows()[0].peak_nav, 500_000, 'all-quoted entry must write exact same intraday peak (500,000) as main')
      assert.equal(s.p9Rows()[0].halted, 0)
    } finally { s.f.close() }
  }
})

test('SA 12/28 substitute-price snapshot_audit dedup: 3 rounds with same missing set emit 1 record; round 4 with changed set emits 2nd', async () => {
  const px = { '2330': 100, '2206': 40, '2454': 80 }
  const s = setupScenario({
    px,
    cash: 50_000,
    risk: RED_RISK,
    prevClose: { '2206': 40, '2454': 80 },
    p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
  })
  try {
    const positions = s.f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE account_id=1').all() as any[]
    const runEval = async (missing: string[]) => {
      const quoteMap = new Map(
        Object.entries(px)
          .filter(([sym]) => !missing.includes(sym))
          .map(([sym, price]) => [sym, { last: price, source: 'shioaji' as const }]),
      )
      return (await withPaperExecutionScope(s.f.ports, () => evaluatePortfolioExitRisk(s.f.env, {
        mode: 'intraday',
        sessionDate: TRADE_DATE,
        positions,
        quoteMap,
        cfg: s.f.cfg,
        baseRisk: RED_RISK,
        prevTradingDay: PREV_TRADE_DATE,
        executionRouting: EXECUTION_ROUTING,
      }))).result
    }

    // Rounds 1-3: same missing set ['2206'] -> only 1 snapshot_audit record written!
    for (let round = 1; round <= 3; round++) {
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:${50 + round}:00+08:00`)
      const res = await runEval(['2206'])
      assert.ok(res.deRiskPlan?.required, `round ${round}: de-risk must be required`)
      const auditEvents = s.events().filter((e) => e.event_type === 'snapshot_audit')
      assert.equal(auditEvents.length, 1, `round ${round}: same missing set ['2206'] must stay deduplicated at 1 record`)
    }

    // Round 4: missing set changes to ['2206', '2454'] -> 2nd snapshot_audit record written!
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:54:00+08:00`)
    const res4 = await runEval(['2206', '2454'])
    assert.ok(res4.deRiskPlan?.required, 'round 4: de-risk must be required')
    const auditEventsAfter4 = s.events().filter((e) => e.event_type === 'snapshot_audit')
    assert.equal(auditEventsAfter4.length, 2, 'round 4: changed missing set [2206,2454] must emit 2nd snapshot_audit record')
    assert.deepEqual(
      JSON.parse(auditEventsAfter4[1].detail_json!).substitute_prices.map((v: any) => v.symbol).sort(),
      ['2206', '2454'],
    )
  } finally { s.f.close() }
})

function seedUnsettledSubscriptionRight(
  paperSql: ReturnType<typeof l4NativeFixture>['sqls']['paper'],
  opts: { symbol: string; eligibleShares: number; ratio: number; exDate?: string },
) {
  const exDate = opts.exDate ?? PREV_TRADE_DATE
  const quantity = Math.round(opts.eligibleShares * opts.ratio)
  const rights = {
    ratio: opts.ratio,
    issued_ratio: opts.ratio,
    subscription_price: 50,
    policy: 'do_not_subscribe',
    payment_start: exDate,
    payment_deadline: '2026-09-25',
    expiry_policy: 'unexercised_original_holder_rights_expire',
    fractional_policy: 'retain_no_automatic_pooling',
    fair_value_per_right: null,
    valuation_status: 'unobservable',
    promotion_eligible: false,
    evidence_checksums: ['a'.repeat(64)],
    quantity,
    whole_quantity: quantity,
  }
  paperSql.prepare(
    `INSERT INTO paper_corporate_entitlements_v1(
      account_id, action_id, symbol, kind, ex_date, rights_json,
      eligible_shares, cash_due, shares_due, whole_shares_due,
      terms_json, source_checksum, recognized_at, settled
    ) VALUES(1, ?, ?, 'subscription', ?, ?, ?, 0, 0, 0, '{}', ?, ?, 0)`,
  ).run(
    `sub-${opts.symbol}-${exDate}`,
    opts.symbol,
    exDate,
    JSON.stringify(rights),
    opts.eligibleShares,
    'b'.repeat(64),
    `${exDate}T00:00:00Z`,
  )
}

test('Card #1043 exit-side currentNavUpperBound: unsettled subscription right upper bound commits peak and triggers P9 on evaluatePortfolioExitRisk', async () => {
  // Holdings: 2330 (2000 @ 120 = 240k), 2206 (2000 @ 35 = 70k), 2454 (2000 @ 80 = 160k) + cash 50k => lower NAV = 520,000.
  // Unsettled subscription right on 2330: 2000 * 0.12 = 240 rights @ 120 => upper bound +28,800 => currentNavUpperBound = 548,800.
  // Conservative interval drawdown = 28,800 / 548,800 = 5.248% >= 5% -> MUST commit peak_nav=548,800 and latch P9 halt.
  // Removing currentNavUpperBound in paperExitTasks.ts drops peak_nav to 520,000 and drawdown to 0% (halted=0), turning this test RED.
  const px = { '2330': 120, '2206': 35, '2454': 80 }
  const s = setupScenario({
    px,
    cash: 50_000,
    prevClose: { '2330': 100, '2206': 40, '2454': 80 },
  })
  try {
    seedUnsettledSubscriptionRight(s.f.sqls.paper, { symbol: '2330', eligibleShares: 2000, ratio: 0.12 })
    const positions = s.f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE account_id=1').all() as any[]
    const quoteMap = new Map(Object.entries(px).map(([sym, price]) => [sym, { last: price, source: 'shioaji' as const }]))
    const res = (await withPaperExecutionScope(s.f.ports, () => evaluatePortfolioExitRisk(s.f.env, {
      mode: 'intraday',
      sessionDate: TRADE_DATE,
      positions,
      quoteMap,
      cfg: s.f.cfg,
      baseRisk: BASE_RISK,
      prevTradingDay: PREV_TRADE_DATE,
      executionRouting: EXECUTION_ROUTING,
    }))).result

    assert.equal(s.p9Rows().length, 1, 'exit-side P9 check must commit a row')
    assert.equal(s.p9Rows()[0].peak_nav, 548_800, 'exit-side P9 peak must incorporate currentNavUpperBound (520,000 + 28,800)')
    assert.equal(s.p9Rows()[0].last_nav, 520_000, 'exit-side P9 last_nav must remain lower bound (520,000)')
    assert.equal(s.p9Rows()[0].halted, 1, 'exit-side P9 must halt when upper-to-lower uncertainty band breaches 5% threshold')
    assert.equal(res.p9Triggered, true)
    assert.equal(res.p9NewlyTriggered, true)
    assert.equal(res.effectivePortfolioRisk.halt, true)
    assert.equal(res.deRiskPlan?.required, true)
  } finally { s.f.close() }
})

test('Card #1043 entry-side currentNavUpperBound: unsettled subscription right upper bound commits peak and halts buy in runIntradayCheck', async () => {
  // Fetch #1 (exit poll inside runIntradayCheck): 2330=100, 2206=40, 2454=80 => lower=490,000, rights=24,000, upper=514,000.
  //   Drawdown = 24,000 / 514,000 = 4.669% < 5% -> exit does NOT halt, commits peak_nav = 514,000.
  // Fetch #2 (entry check in paperEntryTasks.ts): 2330=120, 2206=35, 2454=80 => lower=520,000 (> prev close 490k so P8 passes),
  //   rights = 240 * 120 = 28,800, upper = 548,800. Drawdown = 28,800 / 548,800 = 5.248% >= 5% -> entry MUST commit peak_nav=548,800
  //   and block pending buy with p9_intraday_drawdown_halt.
  // Removing currentNavUpperBound in paperEntryTasks.ts keeps upper=lower=520,000 (peak_nav=520,000, drawdown=0%, halted=0), turning this test RED.
  const s = setupScenario({
    px: { '2330': 100, '2206': 40, '2454': 80 },
    cash: 50_000,
    nowIso: `${TRADE_DATE}T09:05:00+08:00`,
    prevClose: { '2330': 100, '2206': 40, '2454': 80 },
    eodMarketRiskLevel: 'green',
  })
  try {
    seedUnsettledSubscriptionRight(s.f.sqls.paper, { symbol: '2330', eligibleShares: 2000, ratio: 0.12 })
    s.f.sqls.core.prepare('INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(99,?,?,?,?)')
      .run('2317', '2317', 'TWSE', 'TWSE')
    s.f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(99,?,?,?,?,?,?)')
      .run(PREV_TRADE_DATE, 100, 100, 100, 100, 50_000)
    const checkedAt = `${TRADE_DATE}T00:30:00Z`
    s.f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedAt)
    s.f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      trade_date: TRADE_DATE,
      status: 'success',
      checked_at: checkedAt,
      source_dates: { 'official.twse_halt': TRADE_DATE, 'official.tpex_halt': TRADE_DATE },
      source_failed_at: {},
    }))
    s.f.kvs.set(`market:corporate_actions:v1:${TRADE_DATE}`, JSON.stringify({
      schema_version: 'paper-corporate-source-v1',
      session_date: TRADE_DATE,
      observed_at: checkedAt,
      source_checksum: '0'.repeat(64),
      covered_symbols: ['2330', '2206', '2454', '2317'],
      actions: [],
      suspensions: [],
      blockers: {},
      tax_basis: 'gross_before_personal_tax',
    }))
    await withPaperExecutionScope(s.f.ports, () => persistPendingBuyActiveState(s.f.env, TRADE_DATE, [{
      symbol: '2317',
      name: '2317',
      signal: 'BUY',
      confidence: 0.85,
      score: 80,
      ml_entry_price: 100,
      ml_stop_loss: 92,
      ml_target1: 115,
      ml_target2: 125,
      atr14: 2,
      reason: 'fixture',
      watch_points: JSON.stringify({ entry_low: 99, entry_high: 101 }),
    } as any]))

    let holdingFetchCount = 0
    const baseFetch = s.f.ports.fetchFrozen
    s.f.ports.fetchFrozen = async (input: any, init?: any) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      const req: string[] = body.symbols ?? []
      const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
      if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
        if (req.includes('2330')) holdingFetchCount++
        const livePx: Record<string, number> = holdingFetchCount >= 2
          ? { '2330': 120, '2206': 35, '2454': 80, '2317': 100 }
          : { '2330': 100, '2206': 40, '2454': 80, '2317': 100 }
        return Response.json({
          data: Object.fromEntries(req.filter((sym) => livePx[sym] != null)
            .map((sym) => [sym, makeBrokerQuote(s.f.ports.nowMs, sym, livePx[sym], lot)])),
        })
      }
      const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
      if (m && m[2] === '2317') {
        return Response.json({ data: makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot) })
      }
      return baseFetch(input, init)
    }

    await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))

    assert.ok(holdingFetchCount >= 2, 'must have executed both exit poll and entry holding quote fetches')
    assert.equal(s.p9Rows().length, 1, 'entry-side P9 check must commit a row')
    assert.equal(s.p9Rows()[0].peak_nav, 548_800, 'entry-side P9 peak must incorporate currentNavUpperBound (520,000 + 28,800)')
    assert.equal(s.p9Rows()[0].last_nav, 520_000, 'entry-side P9 last_nav must remain lower bound (520,000)')
    assert.equal(s.p9Rows()[0].halted, 1, 'entry-side P9 must halt when upper-to-lower uncertainty band breaches 5% threshold')
    const buyHalt = s.events().find((e) => e.side === 'buy' && e.reason === 'p9_intraday_drawdown_halt')
    assert.ok(buyHalt, 'pending buy must be blocked with p9_intraday_drawdown_halt by entry-side checkP9IntradayDrawdown')
  } finally { s.f.close() }
})
