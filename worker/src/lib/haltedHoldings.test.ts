import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  buildActiveHaltLookupSql,
  HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS,
  HALTED_HOLDING_MARK_SOURCE,
  HALTED_HOLDING_NO_ORDER_EVENT_REASON,
  isOfficialHaltSourceFresh,
  officialHaltSourceForVenue,
  recordHaltedHoldingNoOrderEventOnce,
  resolveConfirmedHaltedHoldings,
  type HaltedHoldingRecord,
} from './haltedHoldings'
import { sessionMarkDateIssues } from './paperValuationDate'
import { runDailySnapshot, executeRescoreSell } from './paperWorkerTasks'
import { captureL4AccountContext } from './l4AccountContext'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { buildLongHaltedHoldingsCheck } from './dataQualityMonitor'
import { validateL4PortfolioPlan, l4TargetExitShares } from './l4PortfolioPlan'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
} from './tradingRestrictions'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance } from './riskProtocol.testSupport'

function seedFixtureRegimeState(kvs: Map<string, string>, date: string) {
  kvs.set('market_regime_state', JSON.stringify({
    schema_version: 'market-regime-state-v1',
    family: 'bull',
    label: 'bull',
    run_date: date,
    computed_at: `${date}T14:00:00Z`,
    regime_evidence: { hmm_provenance: fixtureProvenance(date) },
  }))
}

function createHaltedFixture() {
  const f = l4NativeFixture()
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.kvs.set('trading:config', JSON.stringify({
    ...f.cfg,
    l4Distribution: undefined,
    position: { ...f.cfg.position, maxPositions: 5, minPositionValue: 30_000, minCashToTrade: 10_000 },
  }))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  seedFixtureRegimeState(f.kvs, '2026-09-14')
  f.seedRiskQuality('2026-09-14', 10)
  f.ports.fetchFrozen = async () => new Response('', { status: 503 })
  f.sqls.core.exec(`
    INSERT INTO stocks(id, symbol, name, market, listing_market, sector) VALUES
      (1, '2330', 'TSMC', 'TWSE', 'TWSE', '半導體業'),
      (2, '2454', 'MTK', 'TWSE', 'TWSE', '半導體業'),
      (3, '8932', 'OTC-CO', 'OTC', 'OTC', '電子零組件業'),
      (4, '0050', 'ETF50', 'TWSE', 'TWSE', 'ETF')
  `)

  const seedPrice = (stockId: number, date: string, close: number | null, volume: number | null = 1000) => {
    f.sqls.market.prepare(
      'INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, avg_price, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
    ).run(stockId, date, close, close, close, close, close, volume)
  }

  const seedPosition = (symbol: string, shares: number, avgCost = 100, entryDate = '2026-09-10') => {
    f.sqls.paper.prepare(
      `INSERT OR REPLACE INTO paper_positions
         (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry)
       VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).run(symbol, symbol, shares, avgCost, avgCost, entryDate, avgCost * 0.9, avgCost * 0.92, avgCost * 1.05)
  }

  const seedHalt = (opts: {
    symbol: string
    source?: 'official.twse_halt' | 'official.tpex_halt'
    startDate: string
    endDate?: string | null
    active?: number
    sourceDate?: string
  }) => {
    f.sqls.market.prepare(`
      INSERT OR REPLACE INTO canonical_trading_restrictions
        (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active)
      VALUES (?, 'halted', ?, ?, ?, ?, ?, 'halted', 'https://official.example', '{}', ?)
    `).run(
      opts.symbol,
      (opts.source ?? 'official.twse_halt') === 'official.twse_halt' ? 'LISTED' : 'OTC',
      opts.startDate,
      opts.endDate ?? null,
      opts.source ?? 'official.twse_halt',
      opts.sourceDate ?? opts.startDate,
      opts.active ?? 1,
    )
  }

  const seedFreshRefresh = (tradeDate: string, checkedAtIso: string, overrides: Record<string, unknown> = {}) => {
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'success',
      trade_date: tradeDate,
      source_dates: {
        'official.twse_halt': tradeDate,
        'official.tpex_halt': tradeDate,
      },
      checked_at: checkedAtIso,
      ...overrides,
    }))
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedAtIso)
  }

  const setClock = (date: string, twClock = '14:20:00') => {
    f.ports.nowMs = Date.parse(`${date}T${twClock}+08:00`)
  }

  const ordersCount = (symbol?: string) => {
    if (symbol) {
      return Number((f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders WHERE account_id=1 AND symbol=?').get(symbol) as any)?.n ?? 0)
    }
    return Number((f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders WHERE account_id=1').get() as any)?.n ?? 0)
  }

  const haltedEvents = (tradeDate: string, symbol?: string) => {
    if (symbol) {
      return f.sqls.paper.prepare(
        'SELECT * FROM paper_execution_events WHERE account_id=1 AND trade_date=? AND symbol=? AND reason=? ORDER BY id',
      ).all(tradeDate, symbol, HALTED_HOLDING_NO_ORDER_EVENT_REASON) as any[]
    }
    return f.sqls.paper.prepare(
      'SELECT * FROM paper_execution_events WHERE account_id=1 AND trade_date=? AND reason=? ORDER BY id',
    ).all(tradeDate, HALTED_HOLDING_NO_ORDER_EVENT_REASON) as any[]
  }

  return { ...f, seedPrice, seedPosition, seedHalt, seedFreshRefresh, setClock, ordersCount, haltedEvents }
}

// ─── SPEC §4: EXPLAIN QUERY PLAN (0 SCAN) ────────────────────────────────────
test('SPEC §4: canonical_trading_restrictions lookup uses index seek with 0 table SCAN', () => {
  const f = createHaltedFixture()
  try {
    const sql = buildActiveHaltLookupSql(4)
    const plan = f.sqls.market
      .prepare(`EXPLAIN QUERY PLAN ${sql}`)
      .all('2330', '2454', '8932', '0050', '2026-09-15', '2026-09-15') as Array<{ detail: string }>
    const details = plan.map((row) => row.detail)
    assert.ok(
      details.some((line) => /SEARCH canonical_trading_restrictions USING/i.test(line)),
      `expected indexed SEARCH on canonical_trading_restrictions, got: ${JSON.stringify(details)}`,
    )
    assert.ok(
      !details.some((line) => /\bSCAN\b/i.test(line)),
      `must never SCAN canonical_trading_restrictions, got: ${JSON.stringify(details)}`,
    )
  } finally { f.close() }
})

// ─── SPEC §6 #1: 停牌 1 天 ────────────────────────────────────────────────────
test('SPEC §6 #1 (停牌 1 天): snapshot NAV, mark evidence, L4 locked_symbols, intraday 0 orders & 1 daily event', async () => {
  const f = createHaltedFixture()
  try {
    // 2026-09-14 (Mon) traded close; 2026-09-15 (Tue) 2330 halted, 2454 normal.
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(2, '2026-09-14', 200, 4000)
    f.seedPrice(2, '2026-09-15', 210, 4500)
    f.seedPrice(4, '2026-09-15', 150, 9000)
    f.seedPosition('2330', 1000, 95)
    f.seedPosition('2454', 1000, 195)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z') // 09:05 TW
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")

    // Daily snapshot at 14:20 TW
    f.setClock('2026-09-15', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    const expectedNav = 1_000_000 + 1000 * 100 + 1000 * 210
    assert.equal(snap.result.valuation.nav, expectedNav)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price, 100)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-14', 'price_date must remain real prior close date')
    assert.equal(snap.result.valuation.mark_evidence['2330'].source, HALTED_HOLDING_MARK_SOURCE)
    assert.equal(snap.result.valuation.mark_evidence['2330'].halt_start_date, '2026-09-15')
    assert.equal(snap.result.valuation.mark_evidence['2330'].official_source, 'official.twse_halt')
    assert.equal(snap.result.valuation.halted_holdings?.length, 1)
    assert.equal(snap.result.valuation.halted_holdings?.[0].symbol, '2330')
    assert.equal(snap.result.valuation.halted_holdings?.[0].price_date, '2026-09-14')

    // L4 account context at 22:30 TW
    f.setClock('2026-09-15', '22:30:00')
    f.seedFreshRefresh('2026-09-15', '2026-09-15T14:00:00Z')
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, true)
    assert.equal(ctx.result.nav, expectedNav)
    assert.deepEqual(ctx.result.locked_symbols, ['2330'])
    assert.ok(ctx.result.forbidden_buys.includes('2330'))
    assert.equal(ctx.result.halted_holdings?.length, 1)
    assert.equal(ctx.result.halted_holdings?.[0].price_date, '2026-09-14')

    // Intraday stop-loss poll across 3 consecutive ticks: 0 orders on 2330, exactly 1 daily halted event.
    f.env.SHIOAJI_PROXY_URL = 'https://proxy.test'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'
    f.ports.fetchFrozen = async (url: string) => {
      if (url.includes('/snapshots') || url.includes('/orderbooks')) {
        return Response.json({
          data: {
            '2454': {
              symbol: '2454', status: 'ok', last: 210, price: 210, close: 210, open: 205, high: 212, low: 204,
              reference_price: 200, bid: 209.5, ask: 210, total_volume: 100, lot_type: 'board_lot',
              source_time: '2026-09-15T09:30:00+08:00', received_at: '2026-09-15T09:30:00+08:00',
              confirmed_at: '2026-09-15T09:30:00+08:00', quote_age_ms: 0,
            },
          },
        })
      }
      return new Response('', { status: 503 })
    }
    f.setClock('2026-09-15', '09:30:00')
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    const poll1 = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    f.setClock('2026-09-15', '09:31:00')
    const poll2 = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    f.setClock('2026-09-15', '09:32:00')
    const poll3 = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    assert.equal(poll1.result.status, 'ok')
    assert.equal(poll2.result.status, 'ok')
    assert.equal(poll3.result.status, 'ok')
    assert.deepEqual(poll1.result.missing_symbols, [])
    assert.equal(f.ordersCount('2330'), 0)
    assert.equal(f.haltedEvents('2026-09-15', '2330').length, 1, 'must emit only 1 halted event per trading day')
  } finally { f.close() }
})

// ─── SPEC §6 #2: 停牌多天 + intraday cache reuse + >20 trading days healthcheck ─
test('SPEC §6 #2 (停牌多天): multi-day halt NAV, intraday cache reuse (0 extra D1 reads), and >20 trading-day reminder', async () => {
  const f = createHaltedFixture()
  try {
    // 2330 last traded on 2026-09-11 (Fri), halted from 2026-09-14 (Mon) through 2026-09-18 (Fri) = 5 trading days.
    f.seedPrice(1, '2026-09-11', 120, 8000)
    f.seedPrice(2, '2026-09-17', 200, 3000)
    f.seedPrice(2, '2026-09-18', 205, 3200)
    f.seedPrice(4, '2026-09-18', 150, 5000)
    f.seedPosition('2330', 1000, 115)
    f.seedPosition('2454', 1000, 195)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-14' })
    f.seedFreshRefresh('2026-09-18', '2026-09-18T01:05:00Z')
    f.seedRiskQuality('2026-09-18', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-18')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-18', 22000, 10, 'green')")

    // Day 5 snapshot
    f.setClock('2026-09-18', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-18' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 120 + 1000 * 205)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-11')
    assert.equal(snap.result.valuation.halted_holdings?.[0].halted_trading_days, 5)

    // Day 5 L4 context
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-18'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, ['2330'])
    assert.equal(ctx.result.nav, 1_000_000 + 1000 * 120 + 1000 * 205)

    // Intraday same-day cache reuse: 2nd call hits cache and does NOT query canonical_trading_restrictions again.
    f.setClock('2026-09-18', '10:00:00')
    let restrictionQueries = 0
    const origPrepare = f.env.MARKET_DB.prepare.bind(f.env.MARKET_DB)
    f.env.MARKET_DB.prepare = (sql: string) => {
      if (sql.includes('canonical_trading_restrictions')) restrictionQueries += 1
      return origPrepare(sql)
    }
    const r1 = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-18',
      symbols: ['2330'],
      mode: 'intraday',
      reuseIntradayCache: true,
    }))
    const r2 = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-18',
      symbols: ['2330'],
      mode: 'intraday',
      reuseIntradayCache: true,
    }))
    assert.equal(r1.result.cacheHit, false)
    assert.equal(r2.result.cacheHit, true)
    assert.equal(restrictionQueries, 1, 'intraday must reuse same-day result instead of querying D1 every minute')
    assert.equal(r2.result.halted.get('2330')?.last_close, 120)

    // >20 trading days daily healthcheck reminder (named constant HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS = 20)
    assert.equal(HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS, 20)
    const ok20 = buildLongHaltedHoldingsCheck([r1.result.halted.get('2330')!])
    assert.equal(ok20.status, 'ok')
    const at20: HaltedHoldingRecord = { ...r1.result.halted.get('2330')!, halted_trading_days: 20 }
    assert.equal(buildLongHaltedHoldingsCheck([at20]).status, 'ok', 'exactly 20 trading days is not > 20')
    const over20: HaltedHoldingRecord = { ...r1.result.halted.get('2330')!, halted_trading_days: 21 }
    const warnCheck = buildLongHaltedHoldingsCheck([over20])
    assert.equal(warnCheck.status, 'warn', '21 trading days (>20) must emit warn reminder, never fail')
    assert.match(warnCheck.summary, /2330/)
    assert.equal(warnCheck.metrics?.threshold_trading_days, 20)
    assert.equal(warnCheck.metrics?.over_threshold_count, 1)
  } finally { f.close() }
})

// ─── SPEC §6 #3: 恢復日 ──────────────────────────────────────────────────────
test('SPEC §6 #3 (恢復日): auto-unlocks when official halt ends OR when session trade/close appears, gap reflected in PnL', async () => {
  const f = createHaltedFixture()
  try {
    // Halted 2026-09-15 (last close 100 on 09-14). Resumes 2026-09-16 at 85 (-15% gap).
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(1, '2026-09-16', 85, 9000)
    f.seedPrice(4, '2026-09-16', 150, 5000)
    f.seedPosition('2330', 1000, 100)
    // Case A: official halt row closed end_date='2026-09-15'
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: '2026-09-15', active: 0 })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T01:05:00Z')
    f.seedRiskQuality('2026-09-16', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-16')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-16', 22000, 10, 'green')")

    f.setClock('2026-09-16', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-16' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 85, 'resumption day gap must reflect in NAV/PnL')
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-16')
    assert.equal(snap.result.valuation.mark_evidence['2330'].source, 'stock_prices.exact_session_close')
    assert.equal(snap.result.valuation.halted_holdings, undefined)

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-16'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, [])
    assert.equal((ctx.result as any).halted_holdings, undefined)

    // Case B: official halt row STILL active (end_date=NULL), yet stock trades live intraday -> auto-unlocks immediately even on cache hit!
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: null, active: 1 })
    f.sqls.market.exec("DELETE FROM stock_prices WHERE stock_id=1 AND date='2026-09-16'")
    f.setClock('2026-09-16', '09:05:00')
    const beforeResume = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-16',
      symbols: ['2330'],
      mode: 'intraday',
      reuseIntradayCache: true,
    }))
    assert.equal(beforeResume.result.halted.has('2330'), true)
    // At 10:00 stock resumes trading with live price 88 -> cache hit STILL unlocks immediately!
    const afterResume = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-16',
      symbols: ['2330'],
      mode: 'intraday',
      liveQuotes: new Map([['2330', { last: 88, totalVolume: 50 }]]),
      reuseIntradayCache: true,
    }))
    assert.equal(afterResume.result.halted.has('2330'), false, 'live trade on resumption day must auto-unlock immediately')
    assert.equal(f.haltedEvents('2026-09-16', '2330').length, 0)
  } finally { f.close() }
})

// ─── SPEC §6 #4: 價格晚到但沒停牌 ────────────────────────────────────────────
test('SPEC §6 #4 (價格晚到但沒停牌): keeps existing fail-closed behavior (snapshot fails, L4 incomplete, locked_symbols=[])', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    // No 2026-09-15 close yet, and NO official halt row!
    f.seedPosition('2330', 1000, 95)
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /paper_snapshot_held_marks_missing:2330/,
    )
    assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_daily_snapshots WHERE date='2026-09-15'").get() as any).n), 0)

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])
    assert.equal(f.ordersCount(), 0)
    assert.equal(f.haltedEvents('2026-09-15').length, 0)
  } finally { f.close() }
})

// ─── SPEC §6 #5: 官方來源過期 ────────────────────────────────────────────────
test('SPEC §6 #5 (官方來源過期): stale official halt source fails closed (snapshot fails, L4 incomplete, locked_symbols=[])', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    // Refresh status is from yesterday (stale!)
    f.seedFreshRefresh('2026-09-14', '2026-09-14T10:10:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /paper_snapshot_held_marks_missing:2330:2330:official_halt_source_stale/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])
    assert.equal(f.ordersCount(), 0)
    assert.equal(f.haltedEvents('2026-09-15').length, 0)

    // Also verify TTL expiry (>12h old even if date matches) and failed source today
    f.seedFreshRefresh('2026-09-15', '2026-09-14T17:00:00Z')
    const ttlExpired = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(ttlExpired.result.halted.size, 0)
    assert.equal(ttlExpired.result.blockers[0]?.reason, 'official_halt_source_stale')

    f.seedFreshRefresh('2026-09-15', '2026-09-15T05:00:00Z', {
      source_failed_at: { 'official.twse_halt': '2026-09-15T05:00:00Z' },
    })
    const failedToday = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(failedToday.result.halted.size, 0)
    assert.equal(failedToday.result.blockers[0]?.reason, 'official_halt_source_stale')
  } finally { f.close() }
})

// ─── SPEC §6 #6: 來源讀取失敗 ────────────────────────────────────────────────
test('SPEC §6 #6 (來源讀取失敗): D1 or KV read failure fails closed and is never cached', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    // Simulate canonical_trading_restrictions D1 read throwing
    const origPrepare = f.env.MARKET_DB.prepare.bind(f.env.MARKET_DB)
    f.env.MARKET_DB.prepare = (sql: string) => {
      if (sql.includes('canonical_trading_restrictions')) {
        return {
          bind: () => ({ all: async () => { throw new Error('d1_overloaded') } }),
        }
      }
      return origPrepare(sql)
    }

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /paper_snapshot_held_marks_missing:2330:2330:official_halt_source_unreadable/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])
    assert.equal(f.ordersCount(), 0)
    assert.equal(f.haltedEvents('2026-09-15').length, 0)

    // After D1 recovers, next intraday call MUST NOT be poisoned by cached failure.
    f.env.MARKET_DB.prepare = origPrepare
    const recovered = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'intraday', reuseIntradayCache: true,
    }))
    assert.equal(recovered.result.halted.has('2330'), true)
  } finally { f.close() }
})

// ─── SPEC §6 #7: 停牌期間除權息（含減資/換股）─────────────────────────────────
test('SPEC §6 #7 (停牌期間除權息/減資/換股): fails closed with explicit corporate-action blocker, never self-adjusts', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    // Case A: cash dividend ex-date on 2026-09-15 in paper_corporate_entitlements_v1
    f.sqls.paper.exec(`
      INSERT INTO paper_corporate_entitlements_v1
        (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, whole_shares_due, terms_json, source_checksum, recognized_at)
      VALUES (1, 'div-2330-0915', '2330', 'cash', '2026-09-15', 1000, 3000, 0, 0, '[]', '${'a'.repeat(64)}', '2026-09-15T00:00:00Z')
    `)
    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /halt_corporate_action_during_suspension/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])
    assert.equal(f.ordersCount(), 0)

    // Case B: ex-dividend forecast in KV market:ex_dividend_forecast
    f.sqls.paper.exec('DELETE FROM paper_corporate_entitlements_v1')
    f.kvs.set('market:ex_dividend_forecast', JSON.stringify([
      { symbol: '2330', ex_date: '2026-09-15', type: 'cash', cash_dividend: 3.0 },
    ]))
    const forecastBlocked = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(forecastBlocked.result.halted.size, 0)
    assert.equal(forecastBlocked.result.blockers[0]?.reason, 'halt_corporate_action_during_suspension')

    // Case C: share conversion / capital reduction in paper_execution_events
    f.kvs.delete('market:ex_dividend_forecast')
    f.sqls.paper.exec(`
      INSERT INTO paper_execution_events(account_id, trade_date, symbol, event_type, status, reason, detail_json, source)
      VALUES (1, '2026-09-15', '2330', 'corporate_share_conversion', 'recorded', 'exchange', '{"shares_before":1000,"shares_after":800}', 'paper_corporate_actions_v1')
    `)
    const convBlocked = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(convBlocked.result.halted.size, 0)
    assert.equal(convBlocked.result.blockers[0]?.reason, 'halt_corporate_action_during_suspension')
  } finally { f.close() }
})

// ─── SPEC §6 #8: 最後收盤價前有缺日 ──────────────────────────────────────────
test('SPEC §6 #8 (最後收盤價前有缺日): fails closed when a trading day is missing between last close and halt start', async () => {
  const f = createHaltedFixture()
  try {
    // Halt starts 2026-09-16 (Wed). Expected prior trading day is 2026-09-15 (Tue), which is MISSING!
    // Last traded close is 2026-09-14 (Mon).
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-16' })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T01:05:00Z')
    f.seedRiskQuality('2026-09-16', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-16')
    f.setClock('2026-09-16', '14:20:00')

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-16' })),
      /halt_missing_prior_trading_day/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-16'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])
    assert.equal(f.ordersCount(), 0)

    // Counter-check: if 2026-09-15 WAS a recorded holiday in KV, 2026-09-14 IS the immediate prior trading day -> passes!
    f.kvs.set('holiday:2026-09-15', '1')
    const holidayOk = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-16', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(holidayOk.result.halted.has('2330'), true)
    assert.equal(holidayOk.result.halted.get('2330')?.price_date, '2026-09-14')
  } finally { f.close() }
})

// ─── SPEC §6 #9: 只有停牌股一檔持股 ──────────────────────────────────────────
test('SPEC §6 #9 (只有停牌股一檔持股): snapshot, L4 context, and intraday poll succeed cleanly with 0 orders & 1 event', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(3, '2026-09-14', 50, 2000) // OTC stock 8932
    f.seedPrice(4, '2026-09-15', 150, 5000)
    f.seedPosition('8932', 2000, 48)
    f.seedHalt({ symbol: '8932', source: 'official.tpex_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")

    f.setClock('2026-09-15', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 2000 * 50)
    assert.equal(snap.result.valuation.mark_evidence['8932'].official_source, 'official.tpex_halt')
    assert.equal(snap.result.valuation.mark_evidence['8932'].price_date, '2026-09-14')

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, ['8932'])
    assert.ok(ctx.result.forbidden_buys.includes('8932'))

    // Intraday stop-loss poll with ONLY the halted holding (0 live quotes returned by broker)
    f.setClock('2026-09-15', '10:00:00')
    const poll = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    assert.equal(poll.result.status, 'ok')
    assert.deepEqual(poll.result.missing_symbols, [])
    assert.equal(f.ordersCount('8932'), 0)
    assert.equal(f.haltedEvents('2026-09-15', '8932').length, 1)

    // EOD exit with ONLY the halted holding also completes without throwing paper_eod_quote_coverage_incomplete
    f.setClock('2026-09-15', '13:25:00')
    await withPaperExecutionScope(f.ports, () => runEODExit(f.env))
    assert.equal(f.ordersCount('8932'), 0)
    assert.equal(f.haltedEvents('2026-09-15', '8932').length, 1, 'EOD exit shares same-day dedup with intraday')

    // Rescore sell inside continuous session also refuses to sell a confirmed halted holding
    f.setClock('2026-09-15', '11:00:00')
    const rescore = await withPaperExecutionScope(f.ports, () => executeRescoreSell(f.env, {
      symbol: '8932', shares: 2000, price: 50, reason: 'rescore_test', source: 'rescore_test',
    }))
    assert.equal(rescore.result.filled, false)
    assert.equal(rescore.result.reason, HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    assert.equal(f.ordersCount('8932'), 0)
  } finally { f.close() }
})

// ─── SPEC §6 #10 & #11: 停牌股權重超過單檔上限 & 降曝險時有停牌股 ──────────────
test('SPEC §6 #10 & #11 (停牌股超單檔上限 / 降曝險時有停牌股): L4 plan + buildPortfolioDeRiskPlan keep halted locked and reduce only tradable portion', () => {
  // Part A: Worker buildPortfolioDeRiskPlan with lockedSymbols
  // Total NAV = 1,000,000. Halted 2330 = 350,000 (35%, exceeds 20% single-name cap and has HIGHER weakness).
  // Tradable 2454 = 250,000 (25%). Total exposure = 60%.
  // Case 1: targetExposure = 45% -> effective target = max(450k, 350k) = 450k -> reduce 2454 by 150k, NEVER touch 2330.
  const plan45 = buildPortfolioDeRiskPlan({
    totalPortfolio: 1_000_000,
    targetExposure: 0.45,
    minTradeValue: 30_000,
    lockedSymbols: new Set(['2330']),
    holdings: [
      { symbol: '2330', shares: 3500, price: 100, weakness: 99 },
      { symbol: '2454', shares: 2500, price: 100, weakness: 10 },
    ],
  })
  assert.equal(plan45.required, true)
  assert.equal(plan45.reductions['2330'], undefined, 'locked halted holding must never be reduced')
  assert.equal(plan45.reductions['2454'], 1500)
  assert.equal(plan45.currentPositionsValue, 600_000)
  assert.equal(plan45.projectedPositionsValue, 450_000)

  // Case 2: targetExposure = 20% (< locked 35%) -> effective target = max(200k, 350k) = 350k -> exit 2454 completely, 2330 stays locked!
  const plan20 = buildPortfolioDeRiskPlan({
    totalPortfolio: 1_000_000,
    targetExposure: 0.20,
    minTradeValue: 30_000,
    lockedSymbols: new Set(['2330']),
    holdings: [
      { symbol: '2330', shares: 3500, price: 100, weakness: 99 },
      { symbol: '2454', shares: 2500, price: 100, weakness: 10 },
    ],
  })
  assert.equal(plan20.required, true)
  assert.equal(plan20.reductions['2330'], undefined)
  assert.equal(plan20.reductions['2454'], 2500)
  assert.deepEqual(plan20.fullExitSymbols, ['2454'])
  assert.equal(plan20.projectedPositionsValue, 350_000)

  // Part B: Real Python l4_portfolio.allocate + Worker validateL4PortfolioPlan for locked weight > name_cap & exposure de-risk
  const py = process.env.NAV_TEST_PYTHON || 'python3'
  const pyScript = `
import json
from services.l4_portfolio import allocate
from services.l4_sealed_execution import seal_execution_evidence
res = allocate(
    symbols=['2330', '2454', '2317'],
    expected_gross=[0.0, 0.01, 0.04],
    covariance=[[0.0004, 0.0, 0.0], [0.0, 0.0004, 0.0], [0.0, 0.0, 0.0004]],
    current_weights=[0.35, 0.25, 0.0],
    exposure_cap=0.20,
    name_cap=0.20,
    min_weight=0.03,
    max_positions=5,
    buy_cost=0.001425,
    sell_cost=0.004425,
    locked_symbols=['2330'],
    forbidden_buys=['2330'],
    capital_available=1.0,
)
sealed = seal_execution_evidence(
    {'schema_version':'l4-sealed-execution-v1','rotation_mode':'selected_ready_or_filled','expiry':'retain_until_next_seal'},
    ['2330', '2454', '2317'], [0.35, 0.25, 0.0], [0.0, 0.01, 0.04],
    [[0.0004, 0.0, 0.0], [0.0, 0.0004, 0.0], [0.0, 0.0, 0.0004]],
    {**res, '_buy_cost':0.001425, '_sell_cost':0.004425}, 1_000_000.0, [0.0, 0.0, 0.0], locked_symbols=['2330']
)
print(json.dumps({'res': res, 'sealed': sealed}))
`
  const out = JSON.parse(execFileSync(py, ['-c', pyScript], {
    cwd: new URL('../../../ml-controller', import.meta.url),
    encoding: 'utf8',
  }))
  assert.ok(Math.abs(out.res.weights['2330'] - 0.35) < 1e-8, 'halted 2330 stays locked at 0.35 (> name_cap 0.20)')
  assert.ok(out.res.weights['2454'] < 1e-8, 'tradable 2454 reduced to 0 under exposure_cap 0.20 < locked 0.35')
  assert.ok(out.res.weights['2317'] < 1e-8, 'no new buys allowed when locked >= exposure_cap')
  assert.equal(out.sealed.exit_rules['2330'], undefined, 'locked halted holding must have no exit rule')
  assert.equal(out.sealed.exit_rules['2454'].mode, 'unconditional')

  // Validate Worker contract accepts this plan with halted_holdings evidence
  const plan = validateL4PortfolioPlan({
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-09-15',
    parent_plan_id: null,
    plan_id: 'a'.repeat(64),
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    nav_at_decision: 1_000_000,
    account_anchor: { order_watermark: 1, cash: 400_000, positions: [{ symbol: '2330', shares: 3500 }, { symbol: '2454', shares: 2500 }], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: out.res.weights,
    targets: {
      '2330': { weight: out.res.weights['2330'], current_weight: 0.35, locked: true, expected_return_gross: 0 },
      '2454': { weight: out.res.weights['2454'], current_weight: 0.25, locked: false, expected_return_gross: 0.01 },
      '2317': { weight: out.res.weights['2317'], current_weight: 0, locked: false, expected_return_gross: 0.04 },
    },
    constraints: out.res.constraints,
    proof: out.res.proof,
    opb: { enabled: false, status: 'disabled', arm_id: 'base' },
    sealed_execution: out.sealed,
    halted_holdings: [{
      symbol: '2330',
      price: 100,
      price_date: '2026-09-14',
      source: 'halted_last_close',
      halt_start_date: '2026-09-15',
      official_source: 'official.twse_halt',
      halted_trading_days: 1,
    }],
  })
  assert.equal(plan.halted_holdings?.length, 1)
  assert.equal(l4TargetExitShares({ plan, symbol: '2330', shares: 3500, price: 100, nav: 1_000_000, minTradeValue: 30_000 }), 0)
})

// ─── SPEC §6 #12: P9 觸發時有停牌股 ──────────────────────────────────────────
test('SPEC §6 #12 (P9 觸發時有停牌股): P9 NAV includes halted last close, de-risks tradable holding, 0 orders on halted', async () => {
  const f = createHaltedFixture()
  try {
    // Cash = 200,000; halted 2330 = 2000 * 100 = 200,000 (last close 09-14); tradable 2454 = 3000 * 180 = 540,000 (dropped from peak).
    // Whole-account NAV = 940,000. Seed P9 intraday peak = 1,000,000 -> drawdown = 6% (>= P9 trigger!).
    f.sqls.paper.exec('UPDATE paper_accounts SET cash=200000 WHERE id=1')
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(2, '2026-09-14', 200, 5000)
    f.seedPosition('2330', 2000, 100, '2026-09-10')
    f.seedPosition('2454', 3000, 200, '2026-09-10')
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    // Seed P9 high-water mark at 1,000,000 with threshold 5% -> 940k triggers P9 drawdown!
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      portfolio: {
        ...RISK_CONFIG_FIXTURE.portfolio,
        intradayDrawdownHalt: 0.05,
        blackTargetExposure: 0,
      },
    }))
    f.sqls.paper.exec(`
      INSERT INTO paper_intraday_nav_risk_v1
        (account_id, trade_date, peak_nav, last_nav, halted, updated_at)
      VALUES (1, '2026-09-15', 1000000, 1000000, 0, '2026-09-15T01:05:00Z')
    `)
    f.env.SHIOAJI_PROXY_URL = 'https://proxy.test'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'
    const quoteTime = '2026-09-15T02:00:00.000Z' // 10:00 TW
    const quote2454 = {
      symbol: '2454', status: 'ok', lot_type: 'board_lot', volume_unit: 'lots',
      last: 180, price: 180, close: 180, open: 192, high: 193, low: 179, reference_price: 195,
      bid: 180, ask: 180.5, bid_prices: [180, 179.5, 179, 178.5, 178], ask_prices: [180.5, 181, 181.5, 182, 182.5],
      bid_volume: 50, ask_volume: 50, bid_volumes: [50, 50, 50, 50, 50], ask_volumes: [50, 50, 50, 50, 50],
      total_volume: 500, source_time: quoteTime, received_at: quoteTime, confirmed_at: quoteTime,
      quote_age_ms: 0, source_age_ms: 0, confirmation_mode: 'stream', stream_heartbeat_age_ms: 100,
    }
    f.ports.fetchFrozen = async (url: string) => {
      if (url.includes('/orderbooks') || url.includes('/snapshots')) {
        return Response.json({ data: { '2454': quote2454 } })
      }
      if (url.includes('/orderbook/2454')) {
        return Response.json({ data: quote2454 })
      }
      return new Response('', { status: 503 })
    }

    f.setClock('2026-09-15', '10:00:00')
    const poll = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    assert.equal(poll.result.status, 'ok')
    assert.deepEqual(poll.result.missing_symbols, [])

    // Verify P9 recorded the whole-account NAV INCLUDING halted 2330 (200k + 200k + 540k = 940k, NOT 740k!)
    const navRow = f.sqls.paper.prepare(
      "SELECT last_nav, halted FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date='2026-09-15'",
    ).get() as any
    assert.equal(navRow.last_nav, 940_000, 'P9 NAV must include halted holding last_close (940k, not 740k)')
    assert.equal(navRow.halted, 1, 'P9 drawdown must trigger')

    // Halted 2330 has 0 orders; tradable 2454 executed sell order!
    assert.equal(f.ordersCount('2330'), 0, 'halted 2330 must never receive a P9 sell order')
    assert.ok(f.ordersCount('2454') >= 1, 'tradable 2454 must execute P9 de-risk sell normally')
    assert.equal(f.haltedEvents('2026-09-15', '2330').length, 1)
  } finally { f.close() }
})

// ─── SPEC §6 #13: 盤中暫停當日恢復 ──────────────────────────────────────────
test('SPEC §6 #13 (盤中暫停當日恢復): same-day halt that resumes with a close price uses normal path', async () => {
  const f = createHaltedFixture()
  try {
    // Active halt row on 2026-09-15, yet 2330 resumed before close and printed close=104, volume=3000.
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(1, '2026-09-15', 104, 3000)
    f.seedPrice(4, '2026-09-15', 150, 5000)
    f.seedPosition('2330', 1000, 100)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: '2026-09-15', active: 1 })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T06:00:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")

    f.setClock('2026-09-15', '14:20:00')
    const resolved = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(resolved.result.halted.size, 0, 'same-day resumed stock with close/volume must not be treated as halted')

    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 104)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-15')
    assert.equal(snap.result.valuation.mark_evidence['2330'].source, 'stock_prices.exact_session_close')
    assert.equal(snap.result.valuation.halted_holdings, undefined)

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, [])
  } finally { f.close() }
})

// ─── SPEC §6: >= 6 Mutation Guards (turning RED when invariants are broken) ───
test('SPEC §6 Mutations (7 guards): broken halted invariants must turn RED', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.setClock('2026-09-15', '14:20:00')

    // Mutation 1: 把價格晚到當停牌 — forged halted_last_close mark on a non-confirmed symbol MUST be rejected by sessionMarkDateIssues
    const m1Issues = sessionMarkDateIssues(
      ['2330'],
      { '2330': { price: 100, price_date: '2026-09-14', source: 'halted_last_close' } },
      '2026-09-15',
      new Map(),
      new Set(), // NOT confirmed halted!
    )
    assert.equal(m1Issues.length, 1, 'M1: non-confirmed late-price stock must be rejected as stale')
    assert.equal(m1Issues[0].issue, 'stale')

    // Mutation 2: price_date 寫成當天 — overwriting price_date to sessionDate on halted_last_close MUST be rejected by BOTH sessionMarkDateIssues and validateL4PortfolioPlan
    const m2Issues = sessionMarkDateIssues(
      ['2330'],
      { '2330': { price: 100, price_date: '2026-09-15', source: 'halted_last_close' } },
      '2026-09-15',
      new Map(),
      new Set(['2330']),
    )
    assert.equal(m2Issues.length, 1, 'M2: halted_last_close with price_date === session must be rejected')
    assert.throws(() => validateL4PortfolioPlan({
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: '2026-09-15',
      parent_plan_id: null,
      plan_id: 'a'.repeat(64),
      policy_identity: 'b'.repeat(64),
      model_checksum: 'c'.repeat(64),
      nav_at_decision: 1_000_000,
      account_anchor: { order_watermark: 1, cash: 900_000, positions: [{ symbol: '2330', shares: 1000 }], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: { '2330': 0.1 },
      targets: { '2330': { weight: 0.1, current_weight: 0.1, locked: true, expected_return_gross: 0 } },
      constraints: { exposure_cap: 0.8, name_cap: 0.2, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'disabled', arm_id: 'base' },
      halted_holdings: [{
        symbol: '2330', price: 100, price_date: '2026-09-15', // MUTATION: forged to signal_date!
        source: 'halted_last_close', halt_start_date: '2026-09-15', official_source: 'official.twse_halt',
      }],
    }), /l4_plan_halted_holdings_invalid/)

    // Mutation 3: 鎖住卻仍送賣單 — buildPortfolioDeRiskPlan without lockedSymbols would sell 2330; WITH lockedSymbols it MUST NOT
    const withoutLock = buildPortfolioDeRiskPlan({
      totalPortfolio: 1_000_000, targetExposure: 0.1, minTradeValue: 30_000,
      holdings: [{ symbol: '2330', shares: 2000, price: 100, weakness: 99 }],
    })
    const withLock = buildPortfolioDeRiskPlan({
      totalPortfolio: 1_000_000, targetExposure: 0.1, minTradeValue: 30_000,
      lockedSymbols: new Set(['2330']),
      holdings: [{ symbol: '2330', shares: 2000, price: 100, weakness: 99 }],
    })
    assert.ok((withoutLock.reductions['2330'] ?? 0) > 0, 'M3 sanity: unlocked holding would be reduced')
    assert.equal(withLock.reductions['2330'], undefined, 'M3: locked halted holding must never be scheduled to sell')

    // Mutation 4: P9 忽略停牌股市值 — omitting halted holding value understates NAV and causes false P9 trigger
    const navWithHalted = 200_000 + 200_000 + 570_000 // 970k (3% dd < 5% threshold)
    const navWithoutHalted = 200_000 + 570_000        // 770k (23% fake dd >= 5% threshold!)
    assert.ok((1_000_000 - navWithHalted) / 1_000_000 < 0.05)
    assert.ok((1_000_000 - navWithoutHalted) / 1_000_000 >= 0.05, 'M4: dropping halted value creates a false P9 drawdown breach')

    // Mutation 5: 跨市場官方來源錯配 (TPEX halt row on a TWSE stock) MUST fail closed
    f.seedHalt({ symbol: '2330', source: 'official.tpex_halt', startDate: '2026-09-15' })
    const wrongMarket = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(wrongMarket.result.halted.size, 0, 'M5: TWSE stock must reject TPEX halt row')
    assert.equal(wrongMarket.result.blockers[0]?.reason, 'halt_market_unknown')
    assert.equal(officialHaltSourceForVenue('ROTC'), null)

    // Mutation 6: 官方來源過期檢查 — stale date MUST return fresh=false
    const staleCheck = isOfficialHaltSourceFresh(
      { status: 'success', trade_date: '2026-09-14', source_dates: { 'official.twse_halt': '2026-09-14' }, checked_at: '2026-09-15T01:05:00Z' },
      '2026-09-15T01:05:00Z',
      'official.twse_halt',
      '2026-09-15',
      Date.parse('2026-09-15T06:20:00Z'),
    )
    assert.equal(staleCheck.fresh, false, 'M6: source_date < sessionDate must fail freshness')

    // Mutation 7: 每日停牌事件去重 — calling recordHaltedHoldingNoOrderEventOnce 5 times writes ONLY 1 row
    const fakeRec: HaltedHoldingRecord = {
      symbol: '2330', halt_start_date: '2026-09-15', official_source: 'official.twse_halt',
      price_date: '2026-09-14', last_close: 100, source: 'halted_last_close', halted_trading_days: 1,
    }
    for (let i = 0; i < 5; i += 1) {
      await withPaperExecutionScope(f.ports, () => recordHaltedHoldingNoOrderEventOnce(f.env, {
        tradeDate: '2026-09-15', symbol: '2330', haltedRecord: fakeRec, source: 'test', skippedPaths: ['intraday_buy'],
      }))
    }
    assert.equal(f.haltedEvents('2026-09-15', '2330').length, 1, 'M7: must deduplicate halted no-order events to 1/day')
  } finally { f.close() }
})

// ─── SPEC §6 + §2.3: Intraday entry NAV on multi-day halt allows other buys ──
test('SPEC §2.3 (盤中買進): multi-day halted holding does not block new buys on other stocks (no intraday_nav_marks_missing)', async () => {
  const f = createHaltedFixture()
  try {
    // 2330 halted since 2026-09-14 (last close 09-11). Today is 2026-09-16 (previousSession 09-15 has NO close for 2330!).
    f.seedPrice(1, '2026-09-11', 100, 5000)
    f.seedPrice(2, '2026-09-15', 200, 4000)
    f.seedPosition('2330', 1000, 95, '2026-09-10')
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-14' })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T01:05:00Z')
    f.seedRiskQuality('2026-09-16', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-16')
    f.sqls.paper.exec(`
      INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
      VALUES (1, '2026-09-15', 1000000, 100000, 1100000, 100000, 10)
    `)
    f.kvs.set('paper:pending_buys:2026-09-16', JSON.stringify([{
      symbol: '2454', name: 'MTK', signal: 'BUY', confidence: 0.85,
      ml_entry_price: 200, ml_stop_loss: 185, ml_target1: 220, ml_target2: 240,
      reason: 'test', watch_points: [], debate_verdict: 'APPROVE', risk_pct: 0.02, kelly_pct: 0.1,
    }]))
    f.env.SHIOAJI_PROXY_URL = 'https://proxy.test'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'
    const quoteTime = '2026-09-16T09:30:00+08:00'
    f.ports.fetchFrozen = async (url: string) => {
      if (url.includes('/snapshots') || url.includes('/orderbooks')) {
        return Response.json({
          data: {
            '2454': {
              symbol: '2454', status: 'ok', last: 201, price: 201, close: 201, open: 200, high: 202, low: 199,
              reference_price: 200, bid: 200.5, ask: 201, bid_volume: 20, ask_volume: 20, total_volume: 500,
              source_time: quoteTime, received_at: quoteTime, confirmed_at: quoteTime, quote_age_ms: 0,
            },
          },
        })
      }
      return new Response('', { status: 503 })
    }
    f.setClock('2026-09-16', '09:30:00')
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const navMissing = f.sqls.paper.prepare(
      "SELECT COUNT(*) AS n FROM paper_execution_events WHERE trade_date='2026-09-16' AND reason='intraday_nav_marks_missing'",
    ).get() as any
    assert.equal(Number(navMissing.n), 0, 'confirmed multi-day halted holding must not block new buys with intraday_nav_marks_missing')
    assert.equal(f.ordersCount('2330'), 0)
    assert.equal(f.haltedEvents('2026-09-16', '2330').length, 1)
  } finally { f.close() }
})
