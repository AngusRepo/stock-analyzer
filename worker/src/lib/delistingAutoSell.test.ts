import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  DELISTING_FORCED_EXIT_REASON,
  DELISTING_REFRESH_STATUS_KEY,
  DELISTING_RESTRICTION_SOURCE,
} from './delistingEvents'
import {
  loadActiveDelistingAnnouncements,
  loadTradingRestrictionBuckets,
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
  refreshDelistingAnnouncements,
} from './tradingRestrictions'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { exitCategory, sellReceiptExitCategory } from './paperExitAttribution'
import { categorizeExitReason } from './paperExitPolicy'
import { isOnCooldown } from './postExit'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance } from './riskProtocol.testSupport'

function createDelistingHarness(tradeDate = '2026-11-11', twClock = '09:00:30') {
  const f = l4NativeFixture()
  f.kvs.set('trading:config', JSON.stringify({
    ...f.cfg,
    l4Distribution: undefined,
    position: { ...f.cfg.position, maxPositions: 5, minPositionValue: 30_000, minCashToTrade: 10_000 },
  }))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('market_regime_state', JSON.stringify({
    schema_version: 'market-regime-state-v1',
    family: 'bull',
    label: 'bull',
    run_date: '2026-11-10',
    computed_at: '2026-11-10T14:00:00Z',
    regime_evidence: { hmm_provenance: fixtureProvenance('2026-11-10') },
  }))
  f.seedRiskQuality('2026-11-10', 10)
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.invalid/webhook'
  f.env.ML_CONTROLLER_URL = 'https://controller.invalid'
  f.env.ML_CONTROLLER_SECRET = 'ctrl-secret'
  f.env.SHIOAJI_PROXY_URL = 'https://shioaji.invalid'
  f.env.PROXY_SERVICE_TOKEN = 'proxy-secret'
  f.ports.nowMs = Date.parse(`${tradeDate}T${twClock}+08:00`)

  f.sqls.core.exec(`
    INSERT INTO stocks(id, symbol, name, market, listing_market, sector) VALUES
      (1, '2314', '台揚', 'TWSE', 'TWSE', '通信網路業'),
      (2, '6488', '環球晶', 'OTC', 'OTC', '半導體業'),
      (3, '5371', '中光電', 'OTC', 'OTC', '光電業'),
      (4, '2330', '台積電', 'TWSE', 'TWSE', '半導體業'),
      (5, '0050', '台灣50', 'TWSE', 'TWSE', 'ETF');
  `)

  const seedClose = (stockId: number, symbol: string, date: string, close: number) => {
    f.sqls.market.prepare(
      'INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)',
    ).run(stockId, date, close, close, close, close, 500000)
    f.sqls.market.prepare(
      `INSERT OR REPLACE INTO canonical_market_daily(stock_id, date, source, as_of_date, open, high, low, close, volume, lineage_json)
       VALUES (?, ?, 'finlab.price', ?, ?, ?, ?, ?, ?, '{}')`,
    ).run(symbol, date, date, close, close, close, close, 500000)
  }

  for (const [id, sym, px] of [[1, '2314', 20], [2, '6488', 350], [3, '5371', 80], [4, '2330', 1000], [5, '0050', 180]] as const) {
    seedClose(id, sym, '2026-11-09', px)
    seedClose(id, sym, '2026-11-10', px)
    seedClose(id, sym, '2026-11-11', px)
    seedClose(id, sym, '2026-11-12', px)
  }

  const seedPosition = (symbol: string, name: string, shares: number, entryPrice: number, entryDate = '2026-11-05') => {
    f.sqls.paper.prepare(`
      INSERT OR REPLACE INTO paper_positions
        (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, original_shares, initial_stop, trailing_stop, highest_since_entry, tp1_price, tp2_price, tp1_hit)
      VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
    `).run(symbol, name, shares, entryPrice, entryPrice, entryDate, shares, entryPrice * 0.9, entryPrice * 0.9, entryPrice, entryPrice * 1.15, entryPrice * 1.3)
  }

  const seedFreshOfficial = (date: string) => {
    const iso = `${date}T00:05:00.000Z`
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'success',
      trade_date: date,
      source_dates: {
        'official.twse_punish': date,
        'official.twse_notice': date,
        'official.tpex_punish': date,
        'official.tpex_notice': date,
        'official.twse_halt': date,
        'official.tpex_halt': date,
      },
      checked_at: iso,
    }))
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, iso)
  }

  const seedDelistingRow = (symbol: string, announcementDate: string, terminationDate: string, subject = `${symbol} 終止上市日期。`) => {
    f.sqls.market.prepare(`
      INSERT OR REPLACE INTO canonical_trading_restrictions
        (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active)
      VALUES (?, 'delisting', 'LISTED', ?, NULL, ?, ?, ?, 'https://www.finlab.tw/delisting_announcements', ?, 1)
    `).run(
      symbol,
      announcementDate,
      DELISTING_RESTRICTION_SOURCE,
      announcementDate,
      `delisting:${symbol}:${subject}`,
      JSON.stringify({
        schema_version: 'delisting-announcement-v1',
        source: DELISTING_RESTRICTION_SOURCE,
        announcement_date: announcementDate,
        termination_date: terminationDate,
        classification: 'confirmed_delisting',
        market: 'LISTED',
        subject,
      }),
    )
  }

  const makeBook = (symbol: string, price: number, refPrice: number, nowMs: number, limitDownLocked = false) => {
    const ts = new Date(nowMs).toISOString()
    return {
      symbol,
      status: 'ok',
      source_time: ts,
      received_at: ts,
      confirmed_at: ts,
      quote_age_ms: 0,
      source_age_ms: 0,
      lot_type: 'board_lot',
      volume_unit: 'lots',
      last: price,
      price,
      open: price,
      high: price,
      low: price,
      reference_price: refPrice,
      total_volume: 10000,
      bid: limitDownLocked ? 0 : price,
      ask: price + 0.1,
      bid_prices: limitDownLocked ? [0, 0, 0, 0, 0] : [price, price - 0.1, price - 0.2, price - 0.3, price - 0.4],
      ask_prices: [price + 0.1, price + 0.2, price + 0.3, price + 0.4, price + 0.5],
      bid_volume: limitDownLocked ? 0 : 50,
      ask_volume: 50,
      bid_volumes: limitDownLocked ? [0, 0, 0, 0, 0] : [50, 50, 50, 50, 50],
      ask_volumes: [50, 50, 50, 50, 50],
    }
  }

  return { ...f, seedClose, seedPosition, seedFreshOfficial, seedDelistingRow, makeBook }
}

test('B.1/B.2/B.3: refreshDelistingAnnouncements persists confirmed delistings for buy-block, excludes transfers/renames/ambiguous, and notifies held stocks once', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedPosition('6488', '環球晶', 1000, 350)
    h.seedPosition('5371', '中光電', 1000, 80)

    const payload = {
      schema_version: 'finlab-delisting-announcements-v1',
      source: DELISTING_RESTRICTION_SOURCE,
      fetched_at: '2026-11-10T10:15:00Z',
      otc_transfer_cross_check: true,
      announcements: [
        {
          symbol: '2314',
          market: 'sii',
          announcement_date: '2026-11-10',
          termination_date: '2026-12-21',
          subject: '台揚科技股份有限公司（公司代號：2314）上市有價證券終止上市日期。',
        },
        {
          symbol: '6488',
          market: 'otc',
          announcement_date: '2026-11-10',
          termination_date: '2026-12-01',
          subject: '公告環球晶圓（股票代號：6488）因上櫃轉上市，自115年12月1日起終止櫃檯買賣。',
        },
        {
          symbol: '5371',
          market: 'otc',
          announcement_date: '2026-11-10',
          termination_date: '2026-11-25',
          subject: '公告中光電投資控股股份有限公司(證券代號：3718)普通股股票於115年11月25日開始在證券商營業處所買賣，暨中強光電股份有限公司(證券代號：5371)有價證券自同日起終止在證券商營業處所買賣。',
        },
        {
          symbol: '910482',
          market: 'sii',
          announcement_date: '2026-11-10',
          termination_date: '2026-12-10',
          subject: '聖馬丁（證券代號：910482）併案繼續列為變更交易方法有價證券、恒大（證券代號：910708）並自115年12月10日終止上市。',
        },
      ],
    }

    h.ports.fetchFrozen = async (input) => {
      assert.ok(String(input).includes('/finlab/delisting-announcements'))
      return Response.json(payload)
    }

    const first = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(first.result.ok, true)
    assert.equal(first.result.confirmedCount, 1)
    assert.equal(first.result.excludedTransferCount, 1)
    assert.equal(first.result.excludedRenameCount, 1)
    assert.equal(first.result.ambiguousCount, 1)

    // Buy-block check via existing loadTradingRestrictionBuckets (ZERO new tables!)
    const buckets = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-10', { refreshOfficialIfStale: false }),
    )
    assert.equal(buckets.result.hardBlockedSymbols.has('2314'), true, 'confirmed delisting must hard-block buys')
    assert.equal(buckets.result.hardBlockedSymbols.has('6488'), false, 'OTC->TWSE transfer must NOT block buys')
    assert.equal(buckets.result.hardBlockedSymbols.has('5371'), false, 'holding-co ticker change must NOT block as delisting')
    assert.equal(buckets.result.hardBlockedSymbols.has('910482'), false, 'ambiguous omnibus must NOT block as delisting')

    // Held notifications: 2314 announced + 5371 notify-only (6488 transfer silent; 910482 not held)
    assert.equal(first.notifications.length, 2)
    assert.ok(first.notifications.some((n) => n.message.includes('2314') && n.message.includes('持股下市公告')))
    assert.ok(first.notifications.some((n) => n.message.includes('5371') && n.message.includes('不自動賣出')))

    // Second refresh same day must NOT duplicate notifications
    const second = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(second.notifications.length, 0, 'notifications must dedup per (symbol, event_type, twDate)')
  } finally {
    h.close()
  }
})

test('B.4/B.5: holds on announcement date, sells 100% right at 09:00 open next trading day (paper + live shadow), zero cooldown, recognized attribution', async () => {
  const h = createDelistingHarness('2026-11-10', '09:00:30')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedPosition('6488', '環球晶', 1000, 350)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-10')
    h.seedFreshOfficial('2026-11-11')

    // Enable live execution shadow client to verify BOTH paper & live sell paths receive the order!
    h.env.LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
    h.env.LIVE_EXECUTION_HMAC_SECRET = 'a'.repeat(32)
    h.env.LIVE_EXECUTION_SHADOW_SCOPE = 'live-trial-test'

    const makeResponse = (books: Record<string, any>) => Response.json({
      status: 'ok',
      data: books,
      orderbooks: books,
      quotes: books,
      snapshots: books,
    })

    const shadowPackets: any[] = []
    h.ports.fetchFrozen = async (input, init) => {
      const url = String(input)
      if (url.includes('/finlab/execution/shadow-relay')) {
        shadowPackets.push(JSON.parse(String(init?.body ?? '{}')).packet)
        return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
      }
      if (url.includes('shioaji.invalid')) {
        return makeResponse({
          '2314': h.makeBook('2314', 20, 20, h.ports.nowMs),
          '6488': h.makeBook('6488', 350, 350, h.ports.nowMs),
        })
      }
      return Response.json({})
    }

    const greenRisk: any = {
      halt: false, forceLiquidate: false, deRiskExistingPositions: false,
      targetExposurePct: 1, maxPositionPct: 0.2, marketRiskLevel: 'green',
      buyConfThreshold: 0.65, sellConfThreshold: 0.55,
    }

    // 1. On announcement date (2026-11-10): notify announced once, DO NOT sell yet
    const day0 = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    assert.equal(day0.result.status, 'ok')
    assert.equal(
      (h.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders WHERE symbol=?').get('2314') as any).n,
      0,
      'must not sell on announcementDate itself',
    )
    assert.equal(day0.notifications.filter((n) => n.message.includes('2314') && n.message.includes('持股下市公告')).length, 1)

    // 2. Next trading day right at 09:00:30 open (NOT waiting for 13:15/13:24!)
    h.ports.nowMs = Date.parse('2026-11-11T09:00:30+08:00')
    const day1 = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    assert.equal(day1.result.status, 'ok')

    // 2314 position fully sold; 6488 untouched
    const pos2314 = h.sqls.paper.prepare('SELECT shares FROM paper_positions WHERE symbol=?').get('2314')
    const pos6488 = h.sqls.paper.prepare('SELECT shares FROM paper_positions WHERE symbol=?').get('6488') as any
    assert.equal(pos2314, undefined, '2314 must be 100% sold')
    assert.equal(pos6488.shares, 1000, 'non-delisting holding must remain untouched')

    // Verify order record, fixed reason, and exit attribution
    const orders = h.sqls.paper.prepare("SELECT * FROM paper_orders WHERE symbol='2314' AND side='sell'").all() as any[]
    assert.equal(orders.length, 1)
    assert.equal(orders[0].shares, 2000)
    const note = JSON.parse(orders[0].note)
    assert.ok(String(note.reason).includes(DELISTING_FORCED_EXIT_REASON))
    assert.equal(note.exit_category, DELISTING_FORCED_EXIT_REASON)
    assert.equal(sellReceiptExitCategory(note), DELISTING_FORCED_EXIT_REASON)
    assert.equal(sellReceiptExitCategory({ reason: `[intraday] ${DELISTING_FORCED_EXIT_REASON} (mkt=20)` }), DELISTING_FORCED_EXIT_REASON)
    assert.equal(exitCategory({ action: 'full_sell', reason: DELISTING_FORCED_EXIT_REASON, exitIntentKind: 'forced_close' }), DELISTING_FORCED_EXIT_REASON)
    assert.equal(categorizeExitReason(DELISTING_FORCED_EXIT_REASON), 'DelistingExit')

    // Zero cooldown needed because buy is already blocked by canonical_trading_restrictions
    assert.equal(await isOnCooldown(h.env.KV, '2314'), false)

    // Live execution shadow received the sell packet for 100% of shares!
    assert.equal(shadowPackets.length, 1, 'live execution path must receive the delisting forced sell intent')
    assert.equal(shadowPackets[0].intent.symbol, '2314')
    assert.equal(shadowPackets[0].intent.side, 'sell')
    assert.equal(shadowPackets[0].intent.requestedShares, 2000)

    // Sold notification emitted ONCE (no duplicate generic Discord sell alert)
    const soldNotifs = day1.notifications.filter((n) => n.message.includes('2314') && n.message.includes(DELISTING_FORCED_EXIT_REASON))
    assert.equal(soldNotifs.length, 1)
  } finally {
    h.close()
  }
})

test('B.4 dedup: hard-stop + PortfolioRisk + L4 + EOD on same day still sell delisting holding ONCE with delisting_forced_exit', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-11')

    // Price dropped -15% (17.0 vs entry 20.0 -> hard stop ALSO triggered!) + PortfolioRisk red-light!
    h.ports.fetchFrozen = async (input) => {
      const url = String(input)
      if (url.includes('shioaji.invalid')) {
        const books = { '2314': h.makeBook('2314', 18.2, 20, h.ports.nowMs) }
        return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
      }
      return Response.json({})
    }

    // Force entry price = 25 so 18.2 is -27% (well past hard stop!) AND pass red-light de-risk state
    h.sqls.paper.prepare("UPDATE paper_positions SET entry_price=25, avg_cost=25 WHERE symbol='2314'").run()
    const redRisk: any = {
      halt: false,
      forceLiquidate: false,
      deRiskExistingPositions: true,
      targetExposurePct: 0.2,
      maxPositionPct: 0.2,
      marketRiskLevel: 'red',
      buyConfThreshold: 0.65,
      sellConfThreshold: 0.55,
    }

    await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, redRisk))
    // Run poll a second time AND runEODExit later same day — must never sell a second time!
    await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, redRisk))
    h.ports.nowMs = Date.parse('2026-11-11T13:20:00+08:00')
    await withPaperExecutionScope(h.ports, () => runEODExit(h.env))

    const orders = h.sqls.paper.prepare("SELECT * FROM paper_orders WHERE symbol='2314' AND side='sell'").all() as any[]
    assert.equal(orders.length, 1, 'must sell exactly ONCE even when hard-stop, PortfolioRisk, and EOD overlap')
    const note = JSON.parse(orders[0].note)
    assert.equal(note.exit_category, DELISTING_FORCED_EXIT_REASON)
  } finally {
    h.close()
  }
})

test('B.4/B.5 unsellable retry: halted Day 1 -> limit-down locked Day 2 -> tradable Day 3 sells 100%, notifications deduped once/day', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-11')
    h.seedFreshOfficial('2026-11-12')
    h.seedFreshOfficial('2026-11-13')

    // Day 1: halted (no quote + active halt row)
    h.sqls.market.prepare(`
      INSERT OR REPLACE INTO canonical_trading_restrictions
        (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active)
      VALUES ('2314', 'halted', 'LISTED', '2026-11-11', '2026-11-11', 'official.twse_halt', '2026-11-11', 'halted', 'https://twse.invalid', '{}', 1)
    `).run()

    let mode: 'halted' | 'limit_down' | 'tradable' = 'halted'
    h.ports.fetchFrozen = async (input) => {
      const url = String(input)
      if (url.includes('shioaji.invalid')) {
        const books = mode === 'halted'
          ? {}
          : mode === 'limit_down'
            ? { '2314': h.makeBook('2314', 18.0, 20.0, h.ports.nowMs, true) }
            : { '2314': h.makeBook('2314', 18.5, 20.0, h.ports.nowMs, false) }
        return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
      }
      return Response.json({})
    }
    const greenRisk: any = {
      halt: false, forceLiquidate: false, deRiskExistingPositions: false,
      targetExposurePct: 1, maxPositionPct: 0.2, marketRiskLevel: 'green',
      buyConfThreshold: 0.65, sellConfThreshold: 0.55,
    }

    // Day 1: 3 polls while halted -> ONLY 1 unsellable notification, 0 sells
    const d1a = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    const d1b = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    const d1c = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    assert.equal(d1a.notifications.filter((n) => n.message.includes('無法賣出')).length, 1)
    assert.equal(d1b.notifications.filter((n) => n.message.includes('無法賣出')).length, 0)
    assert.equal(d1c.notifications.filter((n) => n.message.includes('無法賣出')).length, 0)
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314'").get() as any).n, 0)

    // Day 2: resumed, but limit-down locked (18.0 vs ref 20.0) -> 2 polls, ONLY 1 unsellable notification, 0 sells
    mode = 'limit_down'
    h.ports.nowMs = Date.parse('2026-11-12T09:05:00+08:00')
    const d2a = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    const d2b = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    assert.equal(d2a.notifications.filter((n) => n.message.includes('無法賣出')).length, 1)
    assert.equal(d2b.notifications.filter((n) => n.message.includes('無法賣出')).length, 0)
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314'").get() as any).n, 0)

    // Day 3: tradable at 09:01 -> sells 100% immediately and notifies 'sold' once
    mode = 'tradable'
    h.ports.nowMs = Date.parse('2026-11-13T09:01:00+08:00')
    const d3 = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    assert.equal(h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2314'").get(), undefined)
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314'").get() as any).n, 1)
    assert.equal(d3.notifications.filter((n) => n.message.includes('2314') && n.message.includes(DELISTING_FORCED_EXIT_REASON)).length, 1)
  } finally {
    h.close()
  }
})

test('B.6 source failure: alerts loudly once/day, preserves prior D1 delisting rows, and never halts normal trading', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    // Existing delisting row from yesterday + a normal holding 2330
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedPosition('2330', '台積電', 1000, 1000)
    h.seedFreshOfficial('2026-11-11')

    h.ports.fetchFrozen = async (input) => {
      const url = String(input)
      if (url.includes('/finlab/delisting-announcements')) {
        return new Response('finlab_delisting_fetch_failed', { status: 502 })
      }
      if (url.includes('shioaji.invalid')) {
        const books = { '2330': h.makeBook('2330', 1010, 1000, h.ports.nowMs) }
        return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
      }
      return Response.json({})
    }

    const r1 = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(r1.result.ok, false)
    assert.ok(r1.notifications.some((n) => n.message.includes('下市公告來源異常')))
    const status = JSON.parse(h.kvs.get(DELISTING_REFRESH_STATUS_KEY)!)
    assert.equal(status.status, 'error')

    // Second failure same day is deduped for notifications
    const r2 = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(r2.result.ok, false)
    assert.equal(r2.notifications.length, 0)

    // Prior delisting row in D1 is STILL intact!
    const active = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(active.result.has('2314'), true, 'source outage must NOT wipe existing delisting rows')

    // Normal trading loop (pollIntradayStopLoss) still runs cleanly without halting!
    const greenRisk: any = {
      halt: false, forceLiquidate: false, deRiskExistingPositions: false,
      targetExposurePct: 1, maxPositionPct: 0.2, marketRiskLevel: 'green',
      buyConfThreshold: 0.65, sellConfThreshold: 0.55,
    }
    const poll = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, greenRisk))
    assert.equal(poll.result.status, 'ok')
    assert.equal((h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2330'").get() as any).shares, 1000)
  } finally {
    h.close()
  }
})
