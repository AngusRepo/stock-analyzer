import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { pollIntradayStopLoss } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { persistPendingBuyActiveState } from './pendingBuyStore'
import { putIntradayPrice } from './paperIntradayPriceCache'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'
import { buildSubstituteValuationAuditDedupKey, resolveHoldingValuations } from './holdingValuation'
import { processCorporateActionsFromSource } from './paperCorporateActions'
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

function makeBrokerQuote(
  nowMs: number,
  symbol: string,
  price: number,
  lotType: 'board_lot' | 'odd_lot' = 'board_lot',
  quoteAgeMs = 0,
  extra?: { referencePrice?: number | null; sourceTime?: string },
) {
  const quoteTime = extra?.sourceTime ?? new Date(nowMs - quoteAgeMs).toISOString()
  const nowIso = new Date(nowMs).toISOString()
  const tick = price < 50 ? 0.05 : price < 100 ? 0.1 : 0.5
  const odd = lotType === 'odd_lot'
  const refPrice = extra && 'referencePrice' in extra ? extra.referencePrice : price
  return {
    symbol,
    status: 'ok',
    source_time: quoteTime,
    received_at: nowIso,
    confirmed_at: quoteTime,
    quote_age_ms: quoteAgeMs,
    source_age_ms: quoteAgeMs,
    lot_type: lotType,
    volume_unit: odd ? 'shares' : 'lots',
    last: price,
    price,
    open: price,
    high: +(price + 5 * tick).toFixed(2),
    low: +(price - 5 * tick).toFixed(2),
    reference_price: refPrice,
    total_volume: 100_000,
    bid: +(price - tick).toFixed(2),
    ask: price,
    bid_prices: [1, 2, 3, 4, 5].map((i) => +(price - i * tick).toFixed(2)),
    ask_prices: [0, 1, 2, 3, 4].map((i) => +(price + i * tick).toFixed(2)),
    bid_volumes: odd ? [5000, 5000, 5000, 5000, 5000] : [500, 500, 500, 500, 500],
    ask_volumes: odd ? [5000, 5000, 5000, 5000, 5000] : [500, 500, 500, 500, 500],
  }
}

interface Card1023FixtureOpts {
  prevClose?: Record<string, number>
  shares?: Record<string, number>
  venues?: Record<string, { market: string; listingMarket: string }>
  cash?: number
  nowIso?: string
  p9Row?: { peakNav: number; lastNav: number; halted: 0 | 1 }
  withPendingBuy?: boolean
}

async function setupCard1023Fixture(opts: Card1023FixtureOpts = {}) {
  const f = l4NativeFixture()
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.ports.nowMs = Date.parse(opts.nowIso ?? `${TRADE_DATE}T10:00:00+08:00`)
  const prevClose = opts.prevClose ?? { '2330': 100, '2206': 40, '2454': 80 }
  const shares = opts.shares ?? { '2330': 2000, '2206': 2000, '2454': 2000 }
  const cash = opts.cash ?? 50_000

  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    portfolio: {
      ...RISK_CONFIG_FIXTURE.portfolio,
      intradayDrawdownHalt: 0.05,
      redTargetExposure: 0.4,
      regimeConfirmSessions: 1,
    },
  }))

  let stockId = 1
  const syms = Object.keys(prevClose)
  for (const s of syms) {
    const id = stockId++
    const venue = opts.venues?.[s] ?? { market: 'TWSE', listingMarket: 'TWSE' }
    f.sqls.core.prepare('INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(?,?,?,?,?)')
      .run(id, s, s, venue.market, venue.listingMarket)
    const sh = shares[s] ?? 2000
    f.sqls.paper.prepare(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price)
       VALUES(1,?,?,?,?,?,'${PREV_TRADE_DATE}',1,1,?,999,9999)`,
    ).run(s, s, sh, prevClose[s], prevClose[s], prevClose[s])
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)')
      .run(id, PREV_TRADE_DATE, prevClose[s], prevClose[s], prevClose[s], prevClose[s], 50_000)
  }

  f.sqls.paper.prepare('UPDATE paper_accounts SET cash=? WHERE id=1').run(cash)
  const prevPositionsVal = syms.reduce((sum, s) => sum + (shares[s] ?? 2000) * prevClose[s], 0)
  f.sqls.paper.prepare(
    'INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,?,?,0,0)',
  ).run(PREV_TRADE_DATE, cash, prevPositionsVal, cash + prevPositionsVal)

  if (opts.p9Row) {
    f.sqls.paper.prepare(
      `INSERT INTO paper_intraday_nav_risk_v1(account_id,trade_date,peak_nav,last_nav,halted,updated_at)
       VALUES(1,?,?,?,?,?)`,
    ).run(TRADE_DATE, opts.p9Row.peakNav, opts.p9Row.lastNav, opts.p9Row.halted, `${TRADE_DATE}T02:00:00Z`)
  }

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
    covered_symbols: [...syms, '2317'],
    actions: [],
    suspensions: [],
    blockers: {},
    tax_basis: 'gross_before_personal_tax',
  }))

  // Seed canonical green market risk & pending buy if entry path is exercised
  if (opts.withPendingBuy) {
    f.sqls.core.prepare('INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(99,?,?,?,?)')
      .run('2317', '2317', 'TWSE', 'TWSE')
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(99,?,?,?,?,?,?)')
      .run(PREV_TRADE_DATE, 100, 100, 100, 100, 50_000)
    f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
      .run('art-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))
    const q = fixtureQuality(PREV_TRADE_DATE, 10, 30000, 30000, undefined, {
      date: PREV_TRADE_DATE, vix: 14, twiiClose: 30000, twiiVol20: 12, twiiBias: 2,
      foreignConsecutiveSell: 0, foreignNet5d: 100, marginRatio: 1.5, adlTrend: 'up', bullAlignmentPct: 75,
    })
    f.sqls.core.prepare(
      'INSERT OR REPLACE INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)',
    ).run(PREV_TRADE_DATE, q.schema_version, q.status, 10, 10, q.json, q.checksum, `${PREV_TRADE_DATE}T14:00:00Z`)
    f.sqls.core.prepare(
      'INSERT OR REPLACE INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,?)',
    ).run(PREV_TRADE_DATE, 'green')
    f.sqls.market.prepare(
      'INSERT OR REPLACE INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,0.65,65)',
    ).run(PREV_TRADE_DATE)
    f.sqls.market.prepare(
      `INSERT OR REPLACE INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
       VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)`,
    ).run(PREV_TRADE_DATE, `${PREV_TRADE_DATE}T14:00:00Z`)
    const regimeState = buildMarketRegimeState({ label: 'bull_market', runDate: PREV_TRADE_DATE, computedAt: `${PREV_TRADE_DATE}T14:00:00Z` })
    regimeState.regime_evidence.hmm_provenance = fixtureProvenance(PREV_TRADE_DATE, q.checksum)
    f.kvs.set('market_regime_state', JSON.stringify(regimeState))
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
    await withPaperExecutionScope(f.ports, () => persistPendingBuyActiveState(f.env, TRADE_DATE, [{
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
  }

  const setLiveQuotes = (
    prices: Record<string, number | { price: number; ageMs?: number; referencePrice?: number | null; sourceTime?: string } | null>,
  ) => {
    f.ports.fetchFrozen = async (input: any, init?: any) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      const req: string[] = body.symbols ?? []
      const lot: 'board_lot' | 'odd_lot' = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
      const build = (sym: string) => {
        const entry = prices[sym]
        if (entry == null) return null
        if (typeof entry === 'number') return makeBrokerQuote(f.ports.nowMs, sym, entry, lot, 0)
        return makeBrokerQuote(f.ports.nowMs, sym, entry.price, lot, entry.ageMs ?? 0, {
          ...('referencePrice' in entry ? { referencePrice: entry.referencePrice } : {}),
          ...(entry.sourceTime ? { sourceTime: entry.sourceTime } : {}),
        })
      }
      if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
        const data: Record<string, any> = {}
        for (const sym of req) {
          const q = build(sym)
          if (q) data[sym] = q
        }
        return Response.json({ data })
      }
      const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
      if (m) {
        const q = build(m[2])
        if (q) return Response.json({ data: q })
      }
      return new Response('not_found', { status: 404 })
    }
  }

  return {
    f,
    setLiveQuotes,
    sells: () => f.sqls.paper.prepare("SELECT symbol, shares, price, note FROM paper_orders WHERE side='sell' ORDER BY id").all() as Array<{ symbol: string; shares: number; price: number; note: string }>,
    p9Rows: () => f.sqls.paper.prepare('SELECT trade_date, peak_nav, last_nav, halted FROM paper_intraday_nav_risk_v1').all() as Array<{ trade_date: string; peak_nav: number; last_nav: number; halted: number }>,
    events: () => f.sqls.paper.prepare('SELECT symbol, side, event_type, status, reason, detail_json, source FROM paper_execution_events ORDER BY id').all() as Array<{ symbol: string | null; side: string | null; event_type: string; status: string; reason: string; detail_json: string | null; source: string | null }>,
  }
}

test('Card #1023 Repro (Entry + Exit): 3 stocks up +8% (peak 525,200) -> next min missing/stale >90s quote -> NEVER false-triggers P9 or sells', async () => {
  // Sub-case A: Entry receives >90s stale quotes on all 3 holdings, KV has today's intraday_last (+8%).
  // Unified valuation order picks intraday_last (525,200) instead of prev_close (490,000) -> no P9!
  {
    const s = await setupCard1023Fixture({ withPendingBuy: true })
    try {
      // Minute 1 (10:00): all 3 stocks rally +8% -> NAV = 525,200 -> peak_nav = 525,200 & intraday:price KV populated
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:00:00+08:00`)
      s.setLiveQuotes({ '2330': 108, '2206': 43.2, '2454': 86.4, '2317': 100 })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].peak_nav, 525_200)
      assert.equal(s.p9Rows()[0].halted, 0)

      // Minute 2 (10:01): exit has live quotes, then entry's holding fetch returns >90s stale quotes (120s old)!
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:01:00+08:00`)
      let holdingBatchCount = 0
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
          if (req.includes('2317')) {
            return Response.json({ data: { '2317': makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot, 0) } })
          }
          holdingBatchCount++
          const ageMs = holdingBatchCount >= 2 ? 120_000 : 0 // >90s stale on entry!
          return Response.json({
            data: {
              '2330': makeBrokerQuote(s.f.ports.nowMs, '2330', 108, lot, ageMs),
              '2206': makeBrokerQuote(s.f.ports.nowMs, '2206', 43.2, lot, ageMs),
              '2454': makeBrokerQuote(s.f.ports.nowMs, '2454', 86.4, lot, ageMs),
            },
          })
        }
        return new Response('not_found', { status: 404 })
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.equal(s.p9Rows()[0].peak_nav, 525_200)
      assert.equal(s.p9Rows()[0].last_nav, 525_200, 'entry must value stale holdings via today intraday_last=525,200')
      assert.equal(s.p9Rows()[0].halted, 0, 'P9 must NOT trigger')
      assert.equal(s.sells().length, 0)
    } finally { s.f.close() }
  }

  // Sub-case B: Exact Card #1023 repro — KV intraday_last is EMPTY (cold/expired), entry misses all 3 quotes
  // -> falls back to prev_close (490,000 = -6.7% vs 525,200 peak) -> MUST NOT trigger P9, MUST NOT sell next round,
  // and MUST record p9_new_trigger_deferred_prev_close audit!
  {
    const s = await setupCard1023Fixture({
      withPendingBuy: true,
      p9Row: { peakNav: 525_200, lastNav: 525_200, halted: 0 },
    })
    try {
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:01:00+08:00`)
      let holdingBatchCount = 0
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
          if (req.includes('2317')) {
            return Response.json({ data: { '2317': makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot, 0) } })
          }
          holdingBatchCount++
          if (holdingBatchCount === 1) {
            // Exit poll: all 3 missing -> E.6 skip (no KV writes!)
            return Response.json({ data: {} })
          }
          // Entry poll: all 3 missing (or >90s stale) -> falls back to prev_close = 490,000 (-6.7%!)
          return Response.json({ data: {} })
        }
        return new Response('not_found', { status: 404 })
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.equal(s.p9Rows()[0].peak_nav, 525_200)
      assert.equal(s.p9Rows()[0].last_nav, 525_200, 'deferred round must NOT overwrite last_nav with unconfirmed prev_close 490k')
      assert.equal(s.p9Rows()[0].halted, 0, 'Card #1023 repro: P9 must NOT newly trigger on prev_close fallback!')

      const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
      assert.equal(deferred.length, 1, 'must record p9_new_trigger_deferred_prev_close audit')
      const detail = JSON.parse(deferred[0].detail_json!)
      assert.deepEqual(detail.prev_close_symbols, ['2206', '2330', '2454'])
      assert.equal(detail.current_nav, 490_000)
      assert.equal(detail.upper_bound_nav, 534_000)

      // Next minute (10:02): quotes recover at +8% -> 0 stocks sold!
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:02:00+08:00`)
      s.setLiveQuotes({ '2330': 108, '2206': 43.2, '2454': 86.4 })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].halted, 0)
      assert.equal(s.sells().length, 0, 'next round MUST sell 0 shares!')
    } finally { s.f.close() }
  }

  // Sub-case C: Exit side repro — 2330 live @ 108, 2206 & 2454 missing + no intraday_last -> prev_close
  // NAV = 50k + 216k + 80k + 160k = 506k (Wait: make 2330=100 so NAV=490k = -6.7% vs 525,200 peak,
  // while upper bound with 2206@44 + 2454@88 = 50k + 200k + 88k + 176k = 514k -> dd=2.13% < 5%) ->
  // Exit MUST defer P9, deduplicate across repeated rounds, and still fire >10m missing-quote alert!
  {
    const s = await setupCard1023Fixture({
      p9Row: { peakNav: 525_200, lastNav: 525_200, halted: 0 },
    })
    try {
      s.setLiveQuotes({ '2330': 100, '2206': null, '2454': null })
      // Round 1 at 10:01
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:01:00+08:00`)
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].halted, 0, 'exit must NOT falsely trigger P9 when upper bound (514k) is within 5% of peak')
      assert.equal(s.sells().length, 0)
      assert.equal(s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close').length, 1)

      // Round 2 at 10:02 (same missing set) -> deduped at 1 p9_deferred audit
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:02:00+08:00`)
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].halted, 0)
      assert.equal(s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close').length, 1, 'same missing set must stay deduped')

      // Missing-quote alert (holding_authoritative_market_data_unavailable) is preserved for 2206 & 2454!
      const missingAlerts = s.events().filter((e) => e.reason === 'holding_authoritative_market_data_unavailable').map((e) => e.symbol).sort()
      assert.deepEqual(missingAlerts, ['2206', '2454'])

      // Round 3: missing set changes to ['2206'] only (2454 live @ 80 -> NAV=490k, upper bound with 2206@44 = 498k -> dd=5.18% >= 5%!)
      // Now 2330 & 2454 live quotes ALONE prove drawdown >= 5% -> P9 TRIGGERS!
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:03:00+08:00`)
      s.setLiveQuotes({ '2330': 100, '2206': null, '2454': 80 })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].halted, 1, 'once live holdings alone prove drawdown >= 5% (proofNav=498k vs 525.2k = 5.18%), P9 MUST trigger!')
      assert.deepEqual(s.sells().map((o) => o.symbol).sort(), ['2330', '2454'])
    } finally { s.f.close() }
  }
})

test('Card #1023 Acceptance: genuine -6.7% drop with ALL live quotes triggers P9 immediately (bit-for-bit parity with main)', async () => {
  const s = await setupCard1023Fixture({
    p9Row: { peakNav: 525_200, lastNav: 525_200, halted: 0 },
  })
  try {
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:05:00+08:00`)
    s.setLiveQuotes({ '2330': 100, '2206': 40, '2454': 80 }) // NAV = 490,000 (-6.70% vs 525,200)
    const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))).result
    assert.deepEqual(res, { status: 'ok', positions: 3, quoted: 3, missing_symbols: [] })
    assert.equal(s.p9Rows()[0].halted, 1, 'genuine -6.7% crash with all live quotes MUST trigger P9 immediately')
    assert.equal(s.p9Rows()[0].last_nav, 490_000)
    assert.deepEqual(
      s.sells().map((o) => [o.symbol, o.shares]).sort(),
      [['2206', 2000], ['2330', 2000], ['2454', 2000]],
    )
    assert.equal(s.events().filter((e) => e.event_type === 'snapshot_audit').length, 0, 'all-live path must emit zero substitute snapshot_audit events')
  } finally { s.f.close() }
})

test('Card #1023 Acceptance: uncomputable price band (ROTC / unrestricted venue) defers new P9 trigger, while already-latched P9 stays latched', async () => {
  // 1) Unlatched: 2206 is ROTC (no 10% limit) -> upper bound uncomputable -> MUST NOT newly trigger P9
  {
    const s = await setupCard1023Fixture({
      venues: {
        '2330': { market: 'TWSE', listingMarket: 'TWSE' },
        '2206': { market: 'OTC', listingMarket: 'ROTC' },
        '2454': { market: 'TWSE', listingMarket: 'TWSE' },
      },
      p9Row: { peakNav: 525_200, lastNav: 525_200, halted: 0 },
    })
    try {
      s.setLiveQuotes({ '2330': 85, '2206': null, '2454': 70 }) // 2330+2454 crashed, but 2206 has NO price limit
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].halted, 0, 'ROTC missing holding has uncomputable upper bound -> must NOT newly trigger P9')
      assert.ok(s.sells().every((o) => !o.note.includes('PortfolioRisk')), 'ROTC uncomputable upper bound must produce 0 PortfolioRisk sells')
      const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
      assert.equal(deferred.length, 1)
      const detail = JSON.parse(deferred[0].detail_json!)
      assert.equal(detail.upper_bound_computable, false)
      assert.equal(detail.upper_bound_nav, null)
      assert.deepEqual(detail.uncomputable_symbols, ['2206'])
    } finally { s.f.close() }
  }

  // 2) Already latched (halted=1): even with ROTC uncomputable upper bound, P9 stays latched and liquidates quoted holdings!
  {
    const s = await setupCard1023Fixture({
      venues: {
        '2330': { market: 'TWSE', listingMarket: 'TWSE' },
        '2206': { market: 'OTC', listingMarket: 'ROTC' },
        '2454': { market: 'TWSE', listingMarket: 'TWSE' },
      },
      p9Row: { peakNav: 525_200, lastNav: 480_000, halted: 1 },
    })
    try {
      s.setLiveQuotes({ '2330': 108, '2206': null, '2454': 86.4 }) // NAV bounced, 2206 uncomputable
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].halted, 1, 'already-latched P9 must NEVER unlatch')
      assert.deepEqual(s.sells().map((o) => o.symbol).sort(), ['2330', '2454'], 'latched P9 must keep liquidating quoted holdings')
    } finally { s.f.close() }
  }
})

test('Card #1023 Acceptance: KV read failure for today intraday_last does NOT falsely trigger P9 on either exit or entry', async () => {
  const s = await setupCard1023Fixture({
    withPendingBuy: true,
    p9Row: { peakNav: 525_200, lastNav: 525_200, halted: 0 },
  })
  try {
    // Seed today's intraday_last, then sabotage KV.get on intraday:price:* to simulate KV outage!
    await withPaperExecutionScope(s.f.ports, async () => {
      await putIntradayPrice(s.f.env.KV, '2206', 43.2, undefined, { quoteTime: `${TRADE_DATE}T09:59:00+08:00`, updatedAt: `${TRADE_DATE}T01:59:00Z` })
      await putIntradayPrice(s.f.env.KV, '2454', 86.4, undefined, { quoteTime: `${TRADE_DATE}T09:59:00+08:00`, updatedAt: `${TRADE_DATE}T01:59:00Z` })
    })
    const origGet = s.f.env.KV.get.bind(s.f.env.KV)
    s.f.env.KV.get = (async (key: string, ...rest: any[]) => {
      if (key.startsWith('intraday:price:')) throw new Error('simulated_kv_intraday_price_read_error')
      return (origGet as any)(key, ...rest)
    }) as any

    // Exit + Entry run with 2330 live @ 100 and 2206/2454 missing -> KV read fails -> falls back to prev_close (490k = -6.7%),
    // upper bound = 514k (-2.13% < 5%) -> MUST NOT falsely trigger P9!
    s.setLiveQuotes({ '2330': 100, '2206': null, '2454': null, '2317': 100 })
    await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
    assert.equal(s.p9Rows()[0].halted, 0, 'KV read failure for intraday_last must NOT falsely trigger P9')
    assert.equal(s.sells().length, 0)
    const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
    assert.equal(deferred.length, 1)
    const detail = JSON.parse(deferred[0].detail_json!)
    assert.equal(detail.intraday_cache_read_failed, true)
    assert.deepEqual(detail.intraday_cache_failed_symbols.sort(), ['2206', '2454'])
  } finally { s.f.close() }
})

test('Card #1023 #4: split dedup key namespaces (derisk vs p9_deferred vs p9) ensure P9 audit is never suppressed by derisk', async () => {
  assert.notEqual(
    buildSubstituteValuationAuditDedupKey({ kind: 'derisk', accountId: 1, sessionDate: TRADE_DATE, symbols: ['2206'] }),
    buildSubstituteValuationAuditDedupKey({ kind: 'p9', accountId: 1, sessionDate: TRADE_DATE, symbols: ['2206'] }),
  )
  assert.notEqual(
    buildSubstituteValuationAuditDedupKey({ kind: 'p9_deferred', accountId: 1, sessionDate: TRADE_DATE, symbols: ['2206'] }),
    buildSubstituteValuationAuditDedupKey({ kind: 'p9', accountId: 1, sessionDate: TRADE_DATE, symbols: ['2206'] }),
  )

  const s = await setupCard1023Fixture({
    p9Row: { peakNav: 520_000, lastNav: 520_000, halted: 0 },
  })
  try {
    // Round 1 (10:01): RED lamp de-risk with 2206 missing (prev_close=40). 2330=105, 2454=82 -> NAV=504k (dd=3.08% < 5%).
    // Writes `derisk_evaluated_with_substitute_prices` under `derisk` namespace.
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:01:00+08:00`)
    s.setLiveQuotes({ '2330': 105, '2206': null, '2454': 82 })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))
    assert.equal(s.events().filter((e) => e.reason === 'derisk_evaluated_with_substitute_prices').length, 1)

    // Restore positions so Round 2/3 still hold all 3 stocks for clean NAV math
    s.f.sqls.paper.prepare("DELETE FROM paper_positions WHERE account_id=1").run()
    for (const [sym, px] of [['2330', 100], ['2206', 40], ['2454', 80]] as const) {
      s.f.sqls.paper.prepare(
        `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price)
         VALUES(1,?,?,2000,?,?,'${PREV_TRADE_DATE}',1,1,?,999,9999)`,
      ).run(sym, sym, px, px, px)
    }
    s.f.sqls.paper.prepare('UPDATE paper_accounts SET cash=50000 WHERE id=1').run()
    s.f.sqls.paper.prepare('DELETE FROM paper_settlements').run()

    // Round 2 (10:02): same missing 2206; 2330=101, 2454=80 -> NAV=492k (dd=5.38% >= 5%), proofNav=500k (dd=3.85% < 5%) ->
    // P9 deferred! Must STILL emit `p9_new_trigger_deferred_prev_close` (NOT suppressed by Round 1 `derisk` key)!
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:02:00+08:00`)
    s.setLiveQuotes({ '2330': 101, '2206': null, '2454': 80 })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].halted, 0)
    assert.equal(s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close').length, 1)

    // Round 3 (10:03): same missing 2206; 2330=90, 2454=75 -> NAV=460k, proofNav=468k (dd=10.0% >= 5%) ->
    // P9 TRIGGERS! Must STILL emit `p9_evaluated_with_substitute_prices` (NOT suppressed by `derisk` or `p9_deferred`)!
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:03:00+08:00`)
    s.setLiveQuotes({ '2330': 90, '2206': null, '2454': 75 })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].halted, 1)
    assert.equal(s.events().filter((e) => e.reason === 'p9_evaluated_with_substitute_prices').length, 1, 'P9 audit must NEVER be suppressed by earlier derisk or p9_deferred audits')
  } finally { s.f.close() }
})

test('Card #1023 #4: resume-day first round without quote must NOT create or raise P9 peak using pre-halt close on exit', async () => {
  // 2454 was halted on PREV_TRADE_DATE (last close 2026-09-10 = 100), resumed today (active=0, end_date=PREV_TRADE_DATE).
  // 2330 is live @ 100. Cash = 50,000.
  for (const p9Row of [undefined, { peakNav: 430_000, lastNav: 430_000, halted: 0 as const }]) {
    const s = await setupCard1023Fixture({
      prevClose: { '2330': 100, '2454': 100 },
      shares: { '2330': 2000, '2454': 2000 },
      cash: 50_000,
      nowIso: `${TRADE_DATE}T09:01:00+08:00`,
      p9Row,
    })
    try {
      // Remove 2454's PREV_TRADE_DATE close and put its pre-halt close on 2026-09-10 + closed halt row on PREV_TRADE_DATE
      const id2454 = (s.f.sqls.core.prepare("SELECT id FROM stocks WHERE symbol='2454'").get() as any).id
      s.f.sqls.market.prepare('DELETE FROM stock_prices WHERE stock_id=?').run(id2454)
      s.f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)')
        .run(id2454, '2026-09-10', 100, 100, 100, 100, 50_000)
      s.f.sqls.market.prepare(
        `INSERT INTO canonical_trading_restrictions
          (symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
         VALUES('2454','halted','LISTED',?,?, 'official.twse_halt', ?, 'halted', 'https://twse.example', '{}', 0)`,
      ).run(PREV_TRADE_DATE, PREV_TRADE_DATE, TRADE_DATE)

      // First round (09:01): 2330 live @ 100, 2454 has no live quote yet -> valued via prior_session_halted_close = 100 (NAV = 450,000).
      // Exit MUST NOT seed peak=450k (when undefined) or raise peak from 430k to 450k!
      s.setLiveQuotes({ '2330': 100, '2454': null })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(
        s.p9Rows()[0]?.peak_nav,
        p9Row?.peakNav,
        'resume-day exit must NOT seed or raise P9 peak using pre-halt close',
      )

      // Next round (09:03): 2454 opens -10% down at 90 (NAV = 430k) -> must NOT falsely trigger P9!
      s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T09:03:00+08:00`)
      s.setLiveQuotes({ '2330': 100, '2454': 90 })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.equal(s.p9Rows()[0].peak_nav, 430_000)
      assert.equal(s.p9Rows()[0].halted, 0, 'resumed stock opening lower must NOT trigger P9')
      assert.ok(s.sells().every((o) => !o.note.includes('PortfolioRisk')), '0 PortfolioRisk sells on resumed stock opening gap')
    } finally { s.f.close() }
  }
})

test('Card #1023 #4: dedup KV read and write failures must NEVER block sell orders', async () => {
  const s = await setupCard1023Fixture({
    p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
  })
  try {
    const origGet = s.f.env.KV.get.bind(s.f.env.KV)
    const origPut = s.f.env.KV.put.bind(s.f.env.KV)
    let dedupGetFailures = 0
    let dedupPutFailures = 0
    s.f.env.KV.get = (async (key: string, ...rest: any[]) => {
      if (key.startsWith('paper:substitute_valuation_audit:')) {
        dedupGetFailures++
        throw new Error('simulated_dedup_kv_read_failure')
      }
      return (origGet as any)(key, ...rest)
    }) as any
    s.f.env.KV.put = (async (key: string, ...rest: any[]) => {
      if (key.startsWith('paper:substitute_valuation_audit:')) {
        dedupPutFailures++
        throw new Error('simulated_dedup_kv_write_failure')
      }
      return (origPut as any)(key, ...rest)
    }) as any

    // RED lamp with 2206 missing (prev_close=40) -> dedup KV read & write both throw,
    // yet sell orders for quoted holdings MUST execute normally!
    s.setLiveQuotes({ '2330': 100, '2206': null, '2454': 80 })
    const res = (await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, RED_RISK))).result
    assert.equal(res.status, 'partial')
    assert.ok(dedupGetFailures >= 1, 'must have exercised dedup KV read failure')
    assert.ok(dedupPutFailures >= 1, 'must have exercised dedup KV write failure')
    const sells = s.sells()
    assert.ok(sells.length >= 1, 'sell orders MUST execute normally even when dedup KV read/write fails')
    assert.ok(sells.every((o) => o.symbol !== '2206'), 'missing-quote 2206 remains locked')
    assert.equal(s.events().filter((e) => e.reason === 'derisk_evaluated_with_substitute_prices').length, 1)
  } finally { s.f.close() }
})

const haltFromToday = (s: Awaited<ReturnType<typeof setupCard1023Fixture>>, symbols: string[]) => {
  for (const symbol of symbols) {
    s.f.sqls.market.prepare(
      `INSERT INTO canonical_trading_restrictions
        (symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
       VALUES(?,'halted','LISTED',?,NULL,'official.twse_halt',?,'halted','https://twse.example','{}',1)`,
    ).run(symbol, TRADE_DATE, TRADE_DATE)
  }
}

test('Card #1023: a holding halted during the session keeps its last trade of today, so an up day never reads as a P9 drawdown', async () => {
  for (const entry of [false, true]) {
    for (const kvFails of [false, true]) {
      const s = await setupCard1023Fixture({ withPendingBuy: entry, shares: { '2330': 1000, '2206': 4000, '2454': 3000 } })
      try {
        s.setLiveQuotes({ '2330': 108, '2206': 43.2, '2454': 86.4, '2317': 100 })
        await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
        const peak = s.p9Rows()[0].peak_nav
        assert.equal(peak, 590_000)

        haltFromToday(s, ['2206', '2454'])
        if (kvFails) {
          const origGet = s.f.env.KV.get.bind(s.f.env.KV)
          s.f.env.KV.get = (async (key: string, ...rest: any[]) => {
            if (key.startsWith('intraday:price:')) throw new Error('simulated_kv_intraday_price_read_error')
            return (origGet as any)(key, ...rest)
          }) as any
        }
        s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:05:00+08:00`)
        s.setLiveQuotes({ '2330': 108, '2206': null, '2454': null, '2317': 100 })
        await withPaperExecutionScope(s.f.ports, async () => {
          if (entry) await runIntradayCheck(s.f.env)
          else await pollIntradayStopLoss(s.f.env, BASE_RISK)
        })
        const label = `entry=${entry} kvFails=${kvFails}`
        assert.deepEqual({ ...s.p9Rows()[0], trade_date: undefined }, { trade_date: undefined, peak_nav: peak, last_nav: peak, halted: 0 }, label)
        assert.equal(s.sells().length, 0, label)
        assert.equal(s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close').length, kvFails ? 1 : 0, label)
      } finally { s.f.close() }
    }
  }
})

test('Card #1023: a holding halted since the open (no trade today) still seeds the P9 peak and a real drop still triggers', async () => {
  const s = await setupCard1023Fixture()
  try {
    haltFromToday(s, ['2206'])
    s.setLiveQuotes({ '2330': 100, '2206': null, '2454': 80 })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].peak_nav, 490_000)
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:01:00+08:00`)
    s.setLiveQuotes({ '2330': 94, '2206': null, '2454': 74 })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].last_nav, 466_000)
    assert.equal(s.p9Rows()[0].halted, 0)
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:02:00+08:00`)
    s.setLiveQuotes({ '2330': 93, '2206': null, '2454': 74 })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].halted, 1)
  } finally { s.f.close() }
})

test('Card #1023: a failed halt price check on a halted holding falls back to the previous close and does not stop new buys', async () => {
  const s = await setupCard1023Fixture({ withPendingBuy: true })
  try {
    haltFromToday(s, ['2454'])
    let failures = 0
    for (const binding of Object.values(s.f.env) as any[]) {
      if (typeof binding?.prepare !== 'function') continue
      const prepare = binding.prepare.bind(binding)
      binding.prepare = (sql: string) => {
        if (/FROM stock_prices/.test(sql) && /date < \?/.test(sql) && /volume IS NOT NULL/.test(sql)) {
          failures++
          throw new Error('simulated_prior_close_read_error')
        }
        return prepare(sql)
      }
    }
    s.setLiveQuotes({ '2330': 100, '2206': 40, '2454': null, '2317': 100 })
    await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
    assert.ok(failures > 0, 'must have exercised the failing halt price check')
    assert.equal(s.events().filter((e) => e.reason === 'intraday_nav_marks_missing').length, 0)
  } finally { s.f.close() }
})

test('Card #1023 SA #2 (Exit): failed halt price check falls back to prev_close without triggering P9, raising peak, or stop-selling the unquoted holding', async () => {
  const injectPriorCloseFailure = (s: Awaited<ReturnType<typeof setupCard1023Fixture>>) => {
    let failures = 0
    for (const binding of Object.values(s.f.env) as any[]) {
      if (typeof binding?.prepare !== 'function') continue
      const prepare = binding.prepare.bind(binding)
      binding.prepare = (sql: string) => {
        if (/FROM stock_prices/.test(sql) && /date < \?/.test(sql) && /volume IS NOT NULL/.test(sql)) {
          failures++
          throw new Error('simulated_prior_close_read_error')
        }
        return prepare(sql)
      }
    }
    return () => failures
  }

  // Case A: No existing peak (and existing lower peak 480k) -> fallback to prev_close (NAV 490k) MUST NOT seed or raise peak.
  for (const p9Row of [undefined, { peakNav: 480_000, lastNav: 480_000, halted: 0 as const }]) {
    const s = await setupCard1023Fixture({ p9Row })
    try {
      haltFromToday(s, ['2454'])
      const failures = injectPriorCloseFailure(s)
      // Set 2454's initial_stop ABOVE prev_close (85 > 80): without a fresh quote, individual stop-loss MUST NOT sell 2454!
      s.f.sqls.paper.prepare("UPDATE paper_positions SET initial_stop=85 WHERE symbol='2454'").run()
      s.setLiveQuotes({ '2330': 100, '2206': 40, '2454': null })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.ok(failures() > 0, 'must have exercised failing halt price check')
      assert.equal(s.p9Rows()[0]?.peak_nav, p9Row?.peakNav, 'failed halt check prev_close must NOT seed or raise P9 peak')
      assert.equal(s.p9Rows()[0]?.halted ?? 0, 0)
      assert.equal(s.sells().length, 0, 'unquoted halted holding must NOT be stop-sold via prev_close')
    } finally { s.f.close() }
  }

  // Case B: Existing higher peak 520k -> prev_close causes apparent -5.77% drop (490k), while upper bound with 2454@88 is 506k (-2.69% < 5%).
  // Exit MUST defer P9 (halted=0), NOT sell unquoted 2454 even with stop=85, and STILL run normal individual stop-loss on quoted 2330!
  {
    const s = await setupCard1023Fixture({ p9Row: { peakNav: 520_000, lastNav: 520_000, halted: 0 } })
    try {
      haltFromToday(s, ['2454'])
      const failures = injectPriorCloseFailure(s)
      s.f.sqls.paper.prepare("UPDATE paper_positions SET initial_stop=85 WHERE symbol='2454'").run()
      s.f.sqls.paper.prepare("UPDATE paper_positions SET initial_stop=105 WHERE symbol='2330'").run()
      s.setLiveQuotes({ '2330': 100, '2206': 40, '2454': null })
      await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      assert.ok(failures() > 0, 'must have exercised failing halt price check')
      assert.equal(s.p9Rows()[0].halted, 0, 'failed halt check prev_close must NOT falsely trigger P9')
      assert.equal(s.p9Rows()[0].peak_nav, 520_000)
      assert.equal(s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close').length, 1)
      // Quoted 2330 triggers its normal individual stop-loss, while unquoted 2454 is untouched!
      assert.deepEqual(s.sells().map((o) => o.symbol), ['2330'])
    } finally { s.f.close() }
  }
})

test('Card #1023 SA #3 + Mutation #1: entry >90s same-day quote values ahead of prev_close when KV is empty, without raising peak or triggering P9', async () => {
  // Subcase A: 2454 has a 120s-old (>90s) same-day quote at 86.4 (ref=80, prev_close=80), KV empty, existing peak=500k (last_nav=495k).
  // - Valuation uses 86.4 (NAV=502,800 -> last_nav moves up to 500,000, NOT prev_close 490,000!)
  // - P9 peak stays 500,000 (NOT raised to 502,800 — kills mutation treating >90s quote as live!)
  {
    const s = await setupCard1023Fixture({
      withPendingBuy: true,
      p9Row: { peakNav: 500_000, lastNav: 495_000, halted: 0 },
    })
    try {
      let inEntryPhase = false
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot: 'board_lot' | 'odd_lot' = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
          if (req.includes('2317')) {
            inEntryPhase = true
            return Response.json({ data: { '2317': makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot, 0) } })
          }
          if (!inEntryPhase) return Response.json({ data: {} }) // exit poll gets no quotes -> KV stays empty
          return Response.json({
            data: {
              '2330': makeBrokerQuote(s.f.ports.nowMs, '2330', 100, lot, 0, { referencePrice: 100 }),
              '2206': makeBrokerQuote(s.f.ports.nowMs, '2206', 40, lot, 0, { referencePrice: 40 }),
              '2454': makeBrokerQuote(s.f.ports.nowMs, '2454', 86.4, lot, 120_000, { referencePrice: 80 }),
            },
          })
        }
        return new Response('not_found', { status: 404 })
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.equal(s.p9Rows()[0].peak_nav, 500_000, 'stale >90s same-day quote must NOT raise P9 peak (kills >90s-as-live mutant)')
      assert.equal(s.p9Rows()[0].last_nav, 500_000, 'entry must value 2454 at stale today quote 86.4 (502.8k capped at 500k), NOT prev_close 80 (490k)')
      assert.equal(s.p9Rows()[0].halted, 0)
    } finally { s.f.close() }
  }

  // Subcase B: No prior P9 row + 120s-old same-day quote -> must NOT seed a P9 peak!
  {
    const s = await setupCard1023Fixture({ withPendingBuy: true })
    try {
      let inEntryPhase = false
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot: 'board_lot' | 'odd_lot' = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
          if (req.includes('2317')) {
            inEntryPhase = true
            return Response.json({ data: { '2317': makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot, 0) } })
          }
          if (!inEntryPhase) return Response.json({ data: {} })
          return Response.json({
            data: {
              '2330': makeBrokerQuote(s.f.ports.nowMs, '2330', 100, lot, 0, { referencePrice: 100 }),
              '2206': makeBrokerQuote(s.f.ports.nowMs, '2206', 40, lot, 0, { referencePrice: 40 }),
              '2454': makeBrokerQuote(s.f.ports.nowMs, '2454', 86.4, lot, 120_000, { referencePrice: 80 }),
            },
          })
        }
        return new Response('not_found', { status: 404 })
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.equal(s.p9Rows().length, 0, 'stale >90s same-day quote must NOT seed a new P9 peak')
    } finally { s.f.close() }
  }

  // Subcase C: 120s-old low same-day quote (2454=72, ref=80, prev_close=80) creates apparent -6.27% drop vs peak 510k
  // (while staying above P8 daily loss threshold vs 490k prev close: 478k = -2.45%), and upper bound with 2454@88
  // limit-up is 510k (0% < 5%) -> MUST NOT newly trigger P9 (kills >90s-as-live mutant)!
  {
    const s = await setupCard1023Fixture({
      withPendingBuy: true,
      p9Row: { peakNav: 510_000, lastNav: 510_000, halted: 0 },
    })
    try {
      let inEntryPhase = false
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = body.symbols ?? []
        const lot: 'board_lot' | 'odd_lot' = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
        if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
          if (req.includes('2317')) {
            inEntryPhase = true
            return Response.json({ data: { '2317': makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot, 0) } })
          }
          if (!inEntryPhase) return Response.json({ data: {} })
          return Response.json({
            data: {
              '2330': makeBrokerQuote(s.f.ports.nowMs, '2330', 102, lot, 0, { referencePrice: 100 }),
              '2206': makeBrokerQuote(s.f.ports.nowMs, '2206', 40, lot, 0, { referencePrice: 40 }),
              '2454': makeBrokerQuote(s.f.ports.nowMs, '2454', 72, lot, 120_000, { referencePrice: 80 }),
            },
          })
        }
        return new Response('not_found', { status: 404 })
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      assert.equal(s.p9Rows()[0].halted, 0, 'stale >90s low quote must NOT trigger P9')
      assert.equal(s.p9Rows()[0].last_nav, 510_000)
      const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
      assert.equal(deferred.length, 1)
      const detail = JSON.parse(deferred[0].detail_json!)
      assert.deepEqual(detail.stale_intraday_quote_symbols, ['2454'])
      assert.equal(detail.current_nav, 478_000)
      assert.equal(detail.upper_bound_nav, 510_000)
    } finally { s.f.close() }
  }

  // Subcase D: Prior-session stale broker quote (dated PREV_TRADE_DATE) is rejected and falls back to prev_close!
  {
    const s = await setupCard1023Fixture()
    try {
      const quoteMap = new Map([
        ['2330', { last: 100, quoteTime: `${TRADE_DATE}T10:00:00+08:00`, referencePrice: 100 }],
        ['2454', { last: 95, quoteTime: `${PREV_TRADE_DATE}T13:25:00+08:00`, referencePrice: 80 }],
      ])
      const liveQuotePrices = new Map([['2330', 100]])
      const res = (await withPaperExecutionScope(s.f.ports, () => resolveHoldingValuations(s.f.env, {
        sessionDate: TRADE_DATE,
        positions: [{ symbol: '2330' }, { symbol: '2454' }],
        quoteMap,
        liveQuotePrices,
        requireExecutableLiveQuoteForSubstitutes: false,
        prevTradingDay: PREV_TRADE_DATE,
      }))).result
      assert.equal(res.effectivePriceMap.get('2454'), 80, 'prior-session broker quote must be ignored in favor of prev_close')
      assert.deepEqual(res.prevCloseSymbols, ['2454'])
      assert.deepEqual(res.staleIntradayQuoteSymbols, [])
    } finally { s.f.close() }
  }
})

test('Card #1023 SA #4 (Mutation #2): P9 upper-bound proof uses corporateBounds.upper, NOT corporateBounds.lower (exit + entry)', async () => {
  // Unsettled subscription rights on 2330: 2000 * 0.1 = 200 rights -> lower = 0, upper = 200 * 100 = 20,000.
  // Peak = 525,200; 2330=100 (200k), 2454=80 (160k), 2206 missing (prev_close=40 -> limitUp=44 = 88k), cash=50k.
  // - Apparent NAV (using lower=0): 490,000 (-6.70% >= 5%)
  // - Proof NAV with corporateBounds.upper (20k): 518,000 (-1.37% < 5%) -> P9 DEFERRED (halted=0)
  // - Proof NAV with corporateBounds.lower (0, MUTANT): 498,000 (-5.18% >= 5%) -> would falsely trigger P9!
  for (const entry of [false, true]) {
    const s = await setupCard1023Fixture({
      withPendingBuy: entry,
      p9Row: { peakNav: 525_200, lastNav: 525_200, halted: 0 },
    })
    try {
      const rightsJson = JSON.stringify({
        ratio: 0.1,
        issued_ratio: 0.1,
        subscription_price: 80,
        payment_start: TRADE_DATE,
        payment_deadline: '2026-09-20',
        policy: 'do_not_subscribe',
        expiry_policy: 'unexercised_original_holder_rights_expire',
        fractional_policy: 'retain_no_automatic_pooling',
        fair_value_per_right: null,
        valuation_status: 'unobservable',
        promotion_eligible: false,
        evidence_checksums: ['c'.repeat(64)],
        quantity: 200,
        whole_quantity: 200,
      })
      s.f.sqls.paper.prepare(
        `INSERT INTO paper_corporate_entitlements_v1
          (account_id,action_id,symbol,kind,ex_date,eligible_shares,terms_json,source_checksum,recognized_at,rights_json)
         VALUES(1,'sub-2330','2330','subscription',?,2000,'[]',?,?,?)`,
      ).run(TRADE_DATE, '0'.repeat(64), `${TRADE_DATE}T00:30:00Z`, rightsJson)

      if (entry) {
        let inEntryPhase = false
        s.f.ports.fetchFrozen = async (input: any, init?: any) => {
          const url = String(input)
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? []
          const lot: 'board_lot' | 'odd_lot' = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
          if (/\/(orderbooks|snapshots|quotes)$/.test(url)) {
            if (req.includes('2317')) {
              inEntryPhase = true
              return Response.json({ data: { '2317': makeBrokerQuote(s.f.ports.nowMs, '2317', 100, lot, 0) } })
            }
            if (!inEntryPhase) return Response.json({ data: {} })
            return Response.json({
              data: {
                '2330': makeBrokerQuote(s.f.ports.nowMs, '2330', 100, lot, 0),
                '2454': makeBrokerQuote(s.f.ports.nowMs, '2454', 80, lot, 0),
              },
            })
          }
          return new Response('not_found', { status: 404 })
        }
        await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      } else {
        s.setLiveQuotes({ '2330': 100, '2206': null, '2454': 80 })
        await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
      }

      const label = `entry=${entry}`
      assert.equal(s.p9Rows()[0].halted, 0, `${label}: upper bound with corporateBounds.upper (518k) must defer P9`)
      const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
      assert.equal(deferred.length, 1, label)
      const detail = JSON.parse(deferred[0].detail_json!)
      assert.equal(detail.upper_bound_nav, 518_000, `${label}: upper_bound_nav must include corporateBounds.upper (20k)`)
    } finally { s.f.close() }
  }
})

test('Card #1023 SA #4 (Mutation #3): P9 upper-bound proof widens today intraday_last to daily limit-up when reference_price is known', async () => {
  // Peak = 500,000; 2330 live @ 90 (180k); 2206 missing -> prev_close=40 (limitUp=44 -> 88k);
  // 2454 missing -> KV intraday_last=72 with reference_price=80 (limitUp=88 -> 176k; un-widened=144k); cash=50k.
  // - Apparent NAV: 50k + 180k + 80k + 144k = 454,000 (-9.20% >= 5%)
  // - Proof NAV WITH widening 2454 to 88: 50k + 180k + 88k + 176k = 494,000 (-1.20% < 5%) -> P9 DEFERRED (halted=0)
  // - Proof NAV WITHOUT widening 2454 (MUTANT keeps 72): 462,000 (-7.60% >= 5%) -> would falsely trigger P9!
  const s = await setupCard1023Fixture({
    p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
  })
  try {
    await withPaperExecutionScope(s.f.ports, () =>
      putIntradayPrice(s.f.env.KV, '2454', 72, undefined, {
        quoteTime: `${TRADE_DATE}T09:58:00+08:00`,
        updatedAt: `${TRADE_DATE}T01:58:00Z`,
        referencePrice: 80,
      }),
    )
    s.setLiveQuotes({ '2330': 90, '2206': null, '2454': null })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].halted, 0, 'widening intraday_last 2454 to limit-up 88 (494k) must defer P9')
    const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
    assert.equal(deferred.length, 1)
    const detail = JSON.parse(deferred[0].detail_json!)
    assert.equal(detail.current_nav, 454_000)
    assert.equal(detail.upper_bound_nav, 494_000, 'upper_bound_nav must widen intraday_last 2454 from 72 to 88')
  } finally { s.f.close() }
})

test('Card #1023 SA #4 (Mutation #4): post-exchange resume day (exchange_ratio != null) treats price band as uncomputable and defers P9', async () => {
  // 2454 was suspended for a share exchange (ratio=0.5, stop_date=PREV_TRADE_DATE, resume_date=TRADE_DATE),
  // pre-halt 4000 shares @ close 40 on 2026-09-10 -> converted on TRADE_DATE to 2000 shares, adjusted close = 40 / 0.5 = 80.
  // Peak = 500,000; 2330 live @ 80 (160k), 2206 live @ 40 (80k), 2454 missing (adjusted prior close = 80 -> 160k), cash = 50k.
  // - Apparent NAV: 450,000 (-10.0% >= 5%)
  // - Naive +10% limit-up on 2454 (88, MUTANT): 466,000 (-6.8% >= 5%) -> would falsely trigger P9!
  // - Real code: exchange_ratio != null -> price_band_uncomputable (upper_bound_nav=null) -> P9 DEFERRED (halted=0)!
  const s = await setupCard1023Fixture({
    prevClose: { '2330': 100, '2206': 40, '2454': 40 },
    shares: { '2330': 2000, '2206': 2000, '2454': 4000 },
    p9Row: { peakNav: 500_000, lastNav: 500_000, halted: 0 },
  })
  try {
    const id2454 = (s.f.sqls.core.prepare("SELECT id FROM stocks WHERE symbol='2454'").get() as any).id
    s.f.sqls.market.prepare('DELETE FROM stock_prices WHERE stock_id=?').run(id2454)
    s.f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)')
      .run(id2454, '2026-09-10', 40, 40, 40, 40, 50_000)

    const checkedAt = `${TRADE_DATE}T00:30:00Z`
    const prevSnapshot = {
      schema_version: 'paper-corporate-source-v1',
      session_date: PREV_TRADE_DATE,
      observed_at: `${PREV_TRADE_DATE}T14:00:00Z`,
      source_checksum: '0'.repeat(64),
      covered_symbols: ['2330', '2206', '2454', '2317'],
      actions: [],
      suspensions: [{
        symbol: '2454',
        stop_date: PREV_TRADE_DATE,
        resume_date: TRADE_DATE,
        kind: 'exchange',
        exchange: 'twse',
        official_source: 'official.corporate_suspension',
      }],
      blockers: {},
      tax_basis: 'gross_before_personal_tax',
    }
    const todaySnapshot = {
      schema_version: 'paper-corporate-source-v1',
      session_date: TRADE_DATE,
      observed_at: checkedAt,
      source_checksum: '0'.repeat(64),
      covered_symbols: ['2330', '2206', '2454', '2317'],
      actions: [{
        action_id: 'ex-2454-resume',
        symbol: '2454',
        kind: 'exchange',
        ex_date: TRADE_DATE,
        payable_date: TRADE_DATE,
        stock_per_share: 0.5,
        cash_per_share: 0,
        stop_date: PREV_TRADE_DATE,
      }],
      suspensions: [],
      blockers: {},
      tax_basis: 'gross_before_personal_tax',
    }
    s.f.kvs.set(`market:corporate_actions:v1:${PREV_TRADE_DATE}`, JSON.stringify(prevSnapshot))
    s.f.kvs.set(`market:corporate_actions:v1:${TRADE_DATE}`, JSON.stringify(todaySnapshot))
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T08:40:00+08:00`)
    await withPaperExecutionScope(s.f.ports, () => processCorporateActionsFromSource(s.f.env, TRADE_DATE))
    assert.equal((s.f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE account_id=1 AND symbol='2454'").get() as any).shares, 2000)
    s.f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:00:00+08:00`)

    s.setLiveQuotes({ '2330': 80, '2206': 40, '2454': null })
    await withPaperExecutionScope(s.f.ports, () => pollIntradayStopLoss(s.f.env, BASE_RISK))
    assert.equal(s.p9Rows()[0].halted, 0, 'post-exchange resume day (exchange_ratio != null) must treat band as uncomputable and defer P9')
    const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
    assert.equal(deferred.length, 1)
    const detail = JSON.parse(deferred[0].detail_json!)
    assert.equal(detail.upper_bound_computable, false)
    assert.equal(detail.upper_bound_nav, null)
    assert.equal(detail.upper_bound_reason, 'price_band_uncomputable')
    assert.deepEqual(detail.uncomputable_symbols, ['2454'])
  } finally { s.f.close() }
})

test('Card #1023 SA #3: with an entry quote >90s old, P9 still triggers when even limit-up proves the drawdown, and is deferred when the quote carries no reference price', async () => {
  // Apparent NAV with 2330@60, 2206@40, 2454@72 (120s old): 50k + 120k + 80k + 144k = 394,000.
  // 2454 at limit-up 88 -> 426,000. Peak 460,000 -> proof drawdown 7.4% >= 5% -> P9 must trigger.
  // Without a reference price the band is unknown -> no proof -> deferred.
  for (const { referencePrice, halted } of [{ referencePrice: 80, halted: 1 }, { referencePrice: null, halted: 0 }]) {
    const s = await setupCard1023Fixture({
      withPendingBuy: true,
      prevClose: { '2330': 62, '2206': 40, '2454': 72 },
      p9Row: { peakNav: 460_000, lastNav: 460_000, halted: 0 },
    })
    try {
      let inEntryPhase = false
      s.f.ports.fetchFrozen = async (input: any, init?: any) => {
        const url = String(input)
        const req: string[] = (init?.body ? JSON.parse(String(init.body)) : {}).symbols ?? []
        if (!/\/(orderbooks|snapshots|quotes)$/.test(url)) return new Response('not_found', { status: 404 })
        const now = s.f.ports.nowMs
        if (req.includes('2317')) {
          inEntryPhase = true
          return Response.json({ data: { '2317': makeBrokerQuote(now, '2317', 100, 'board_lot', 0) } })
        }
        if (!inEntryPhase) return Response.json({ data: {} })
        return Response.json({ data: {
          '2330': makeBrokerQuote(now, '2330', 60, 'board_lot', 0),
          '2206': makeBrokerQuote(now, '2206', 40, 'board_lot', 0),
          '2454': makeBrokerQuote(now, '2454', 72, 'board_lot', 120_000, { referencePrice }),
        } })
      }
      await withPaperExecutionScope(s.f.ports, () => runIntradayCheck(s.f.env))
      const label = `referencePrice=${referencePrice}`
      assert.equal(s.p9Rows()[0].halted, halted, label)
      assert.equal(s.p9Rows()[0].peak_nav, 460_000, label)
      const deferred = s.events().filter((e) => e.reason === 'p9_new_trigger_deferred_prev_close')
      assert.equal(deferred.length, halted ? 0 : 1, label)
      if (!halted) {
        const detail = JSON.parse(deferred[0].detail_json!)
        assert.deepEqual(detail.stale_intraday_quote_symbols, ['2454'], label)
        assert.equal(detail.upper_bound_nav, null, label)
      }
    } finally { s.f.close() }
  }
})

test('Card #1023 SA #3: a book updated today whose last trade is from a prior session is not today\'s price', async () => {
  const s = await setupCard1023Fixture()
  try {
    const resolve = (quote: Record<string, unknown>) => withPaperExecutionScope(s.f.ports, () => resolveHoldingValuations(s.f.env, {
      sessionDate: TRADE_DATE,
      positions: [{ symbol: '2330' }, { symbol: '2454' }],
      quoteMap: new Map([
        ['2330', { last: 100, quoteTime: `${TRADE_DATE}T10:00:00+08:00` }],
        ['2454', quote as any],
      ]) as any,
      liveQuotePrices: new Map([['2330', 100]]),
      requireExecutableLiveQuoteForSubstitutes: false,
      prevTradingDay: PREV_TRADE_DATE,
    })).then((r: any) => r.result)
    const book = { last: 95, quoteTime: `${TRADE_DATE}T09:55:00+08:00`, lastTradeTime: `${PREV_TRADE_DATE}T13:25:00+08:00` }
    for (const quote of [book, { ...book, confirmationMode: 'quote_session_static_book', confirmationTime: `${TRADE_DATE}T09:55:00+08:00` }]) {
      const prior = await resolve(quote)
      assert.equal(prior.effectivePriceMap.get('2454'), 80)
      assert.deepEqual(prior.prevCloseSymbols, ['2454'])
    }
    const today = await resolve({ last: 95, quoteTime: `${TRADE_DATE}T09:55:00+08:00`, lastTradeTime: `${TRADE_DATE}T09:50:00+08:00` })
    assert.equal(today.effectivePriceMap.get('2454'), 95)
    assert.deepEqual(today.staleIntradayQuoteSymbols, ['2454'])
  } finally { s.f.close() }
})
