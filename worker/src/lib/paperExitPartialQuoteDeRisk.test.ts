import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { evaluatePortfolioExitRisk, pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { putIntradayPrice } from './paperIntradayPriceCache'
import { fiveSlotHoldingWeaknessScore } from './fiveSlotCapitalAllocator'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { HALTED_HOLDING_NO_ORDER_EVENT_REASON } from './haltedHoldings'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'
import type { CircuitBreakerState } from './riskTypes'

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
    events: () => f.sqls.paper.prepare('SELECT symbol, event_type, status, reason, detail_json, source FROM paper_execution_events ORDER BY id').all() as Array<{ symbol: string | null; event_type: string; status: string; reason: string; detail_json: string | null; source: string | null }>,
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
    }))).result
    assert.deepEqual(evalEod.deRiskPlan, expectedPlan, 'EOD unified helper plan must match baseline bit-for-bit')
    assert.deepEqual(evalEod.substituteValuations, [])
    assert.deepEqual(evalEod.missingValuationSymbols, [])
    assert.equal(evalEod.effectivePortfolioRisk.valuationSubstitutes, undefined)
    assert.equal(evalEod.effectivePortfolioRisk.evidenceNotes, undefined)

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
    assert.equal(parsedState.evidenceNotes, undefined)
  } finally { s.f.close() }
})
