import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  DELISTING_FORCED_EXIT_REASON,
  DELISTING_NOTIFY_DEDUP_PREFIX,
  DELISTING_NOTIFY_TTL_SECONDS,
  DELISTING_REFRESH_STATUS_KEY,
  DELISTING_RESTRICTION_SOURCE,
  notifyDelistingSourceFailureOnce,
} from './delistingEvents'
import {
  loadActiveDelistingAnnouncements,
  loadExpiredDelistingAnnouncementsForSymbols,
  loadTradingRestrictionBuckets,
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
  refreshDelistingAnnouncements,
} from './tradingRestrictions'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { exitCategory, sellReceiptExitCategory } from './paperExitAttribution'
import { categorizeExitReason } from './paperExitPolicy'
import { isOnCooldown } from './postExit'
import { invalidateConfigCache } from './tradingConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'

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

const notice = (symbol: string, market: string, subject: string, extra: Record<string, unknown> = {}) => ({
  symbol, market, announcement_date: '2026-11-10', termination_date: '2026-12-21', subject, ...extra,
})
const LISTED_SUBJECT = '台揚科技股份有限公司（公司代號：2314）上市有價證券終止上市日期。'
const GREEN_RISK: any = {
  halt: false, forceLiquidate: false, deRiskExistingPositions: false,
  targetExposurePct: 1, maxPositionPct: 0.2, marketRiskLevel: 'green',
  buyConfThreshold: 0.65, sellConfThreshold: 0.55,
}

test('CR F1: an empty announcement list is a source failure, not "no delistings"', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.ports.fetchFrozen = async () => Response.json({ announcements: [] })
    const run = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(run.result.ok, false)
    assert.equal(run.notifications.length, 1)
  } finally { h.close() }
})

test('CR F2: a controller downgrade is never upgraded back, and a reclassified notice stops blocking and selling', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    const subject = '公告環球晶圓（股票代號：6488）自115年12月21日起終止櫃檯買賣。'
    let rows = [notice('6488', 'otc', subject), notice('2314', 'sii', LISTED_SUBJECT)]
    h.ports.fetchFrozen = async () => Response.json({ announcements: rows })
    const refresh = () => withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    const active = async () => [...(await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))).result.keys()].sort()
    await refresh()
    assert.deepEqual(await active(), ['2314', '6488'])
    // The registry being down says nothing about the notice: keep the earlier decision.
    rows = [notice('6488', 'otc', subject, { classification: 'ambiguous_notify_only', classification_reason: 'otc_transfer_registry_unavailable' }), rows[1]]
    assert.equal((await refresh()).result.confirmedCount, 1)
    assert.deepEqual(await active(), ['2314', '6488'])
    rows = [notice('6488', 'otc', subject, { classification: 'excluded_transfer', classification_reason: 'otc_to_twse_transfer_registry' }), rows[1]]
    await refresh()
    assert.deepEqual(await active(), ['2314'])
    const buckets = await withPaperExecutionScope(h.ports, () => loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }))
    assert.equal(buckets.result.hardBlockedSymbols.has('6488'), false)
    assert.equal(buckets.result.hardBlockedSymbols.has('2314'), true)
  } finally { h.close() }
})

test('CR F3: block and auto-sell end with the listing, so a code listed again later is untouched', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.ports.fetchFrozen = async () => Response.json({ announcements: [notice('2314', 'sii', LISTED_SUBJECT)] })
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    const has = async (d: string) => (await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, d))).result.has('2314')
    assert.deepEqual([await has('2026-11-11'), await has('2026-12-21'), await has('2026-12-22')], [true, true, false])
  } finally { h.close() }
})

test('CR F4: only classified FinLab rows sell; the read seeks (source, active)', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.sqls.market.exec("INSERT INTO stock_trading_restrictions(symbol,restriction_type,source,start_date,active) VALUES('2330','delisting','manual','2026-11-10',1)")
    const seen: string[] = []
    const prepare = h.env.MARKET_DB.prepare.bind(h.env.MARKET_DB)
    h.env.MARKET_DB.prepare = (sql: string) => { seen.push(sql); return prepare(sql) }
    const active = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(active.result.size, 0)
    assert.equal(seen.length, 1)
    const production = new DatabaseSync(':memory:')
    production.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
    const plan = production.prepare('EXPLAIN QUERY PLAN ' + seen[0]).all('s', 'd') as any[]
    production.close()
    assert.ok(plan.some((r) => /source=\? AND active=\?/.test(r.detail)), JSON.stringify(plan))
  } finally { h.close() }
})

test('CR F5: an unreadable restriction list alerts once and leaves other holdings running', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.env.MARKET_DB.prepare = () => { throw new Error('d1_overloaded') }
    const run = await withPaperExecutionScope(h.ports, async () => [
      (await loadActiveDelistingAnnouncements(h.env, '2026-11-11')).size, (await loadActiveDelistingAnnouncements(h.env, '2026-11-11')).size])
    assert.deepEqual(run.result, [0, 0])
    assert.equal(run.notifications.filter((n) => n.message.includes('下市名單讀取異常')).length, 1)
  } finally { h.close() }
})

test('CR F6: a slow announcement source never runs before the exits of the same minute', async (t) => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-11')
    let sharesWhenSourceCalled: unknown = 'source_not_called'
    h.ports.fetchFrozen = async (input) => {
      if (String(input).includes('/finlab/delisting-announcements')) {
        sharesWhenSourceCalled = (h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2314'").get() as any)?.shares ?? 0
        return new Response('down', { status: 502 })
      }
      const books = { '2314': h.makeBook('2314', 20, 20, h.ports.nowMs) }
      return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
    }
    // A paper execution scope (replay) skips the refresh, so this one runs unscoped, as production does.
    t.mock.timers.enable({ apis: ['Date'], now: h.ports.nowMs })
    t.mock.method(globalThis, 'fetch', h.ports.fetchFrozen as typeof fetch)
    await pollIntradayStopLoss(h.env, GREEN_RISK)
    assert.equal(sharesWhenSourceCalled, 0, 'the position must already be sold when the source is contacted')
  } finally { h.close() }
})

test('CR: the closing exit run sells a due delisting holding on its own', async () => {
  const h = createDelistingHarness('2026-11-11', '13:20:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-11')
    h.ports.fetchFrozen = async () => {
      const books = { '2314': { ...h.makeBook('2314', 20, 20, h.ports.nowMs), low: 19 } }
      return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
    }
    await withPaperExecutionScope(h.ports, () => runEODExit(h.env))
    const orders = h.sqls.paper.prepare("SELECT shares, note FROM paper_orders WHERE symbol='2314' AND side='sell'").all() as any[]
    assert.deepEqual(orders.map((o) => [o.shares, JSON.parse(o.note).exit_category]), [[2000, DELISTING_FORCED_EXIT_REASON]])
  } finally { h.close() }
})

test('CR F7: a halted holding writes one unsellable event per day, not one per minute', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-11')
    h.ports.fetchFrozen = async () => Response.json({ status: 'ok', data: {}, orderbooks: {}, quotes: {}, snapshots: {} })
    for (let i = 0; i < 4; i++) await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='delisting_forced_exit_unsellable'").get() as any).n, 1)
  } finally { h.close() }
})

test('SA #1: delistingAutoSell.enabled=false still buy-blocks & notifies, skips auto-sell; absent/true auto-sells', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedFreshOfficial('2026-11-10')
    h.seedFreshOfficial('2026-11-11')

    // Set trading:config.delistingAutoSell.enabled = false
    const rawCfg = JSON.parse(h.kvs.get('trading:config')!)
    h.kvs.set('trading:config', JSON.stringify({ ...rawCfg, delistingAutoSell: { enabled: false } }))

    h.ports.fetchFrozen = async (input) => {
      if (String(input).includes('/finlab/delisting-announcements')) {
        return Response.json({ announcements: [notice('2314', 'sii', LISTED_SUBJECT)] })
      }
      const books = { '2314': { ...h.makeBook('2314', 20, 20, h.ports.nowMs), low: 19 } }
      return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
    }

    // 1. Refresh still buy-blocks AND notifies announced
    const refreshed = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(refreshed.result.ok, true)
    assert.equal(refreshed.notifications.filter((n) => n.message.includes('2314') && n.message.includes('持股下市公告')).length, 1)
    const buckets = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }),
    )
    assert.equal(buckets.result.hardBlockedSymbols.has('2314'), true, 'enabled=false must STILL buy-block')

    // 2. Next trading day: both intraday & EOD skip auto-sell while enabled=false
    h.ports.nowMs = Date.parse('2026-11-11T09:01:00+08:00')
    await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    h.ports.nowMs = Date.parse('2026-11-11T13:20:00+08:00')
    await withPaperExecutionScope(h.ports, () => runEODExit(h.env))
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314' AND side='sell'").get() as any).n, 0, 'enabled=false must skip auto-sell')
    assert.equal((h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2314'").get() as any).shares, 2000)

    // 3. Remove delistingAutoSell field (absent -> defaults to true): auto-sell immediately executes!
    h.kvs.set('trading:config', JSON.stringify(rawCfg))
    invalidateConfigCache()
    h.ports.nowMs = Date.parse('2026-11-11T09:02:00+08:00')
    await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314' AND side='sell'").get() as any).n, 1, 'absent delistingAutoSell must default to true and auto-sell')
    assert.equal(h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2314'").get(), undefined)
  } finally { h.close() }
})

test('SA #2: past terminationDate stops retries, sends ONE manual-intervention alert across days, and keeps position intact', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20, '2026-11-05')
    h.seedFreshOfficial('2026-12-22')
    h.seedFreshOfficial('2026-12-23')

    // Write delisting via real refresh path (sets end_date = terminationDate = 2026-12-21)
    h.ports.fetchFrozen = async (input) => {
      if (String(input).includes('/finlab/delisting-announcements')) {
        return Response.json({ announcements: [notice('2314', 'sii', LISTED_SUBJECT)] })
      }
      // Terminated stock has no live quotes
      return Response.json({ status: 'ok', data: {}, orderbooks: {}, quotes: {}, snapshots: {} })
    }
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))

    // Verify expired delisting query uses (source, active) index
    const seen: string[] = []
    const origPrepare = h.env.MARKET_DB.prepare.bind(h.env.MARKET_DB)
    h.env.MARKET_DB.prepare = (sql: string) => { seen.push(sql); return origPrepare(sql) }
    const expiredCheck = await withPaperExecutionScope(h.ports, () =>
      loadExpiredDelistingAnnouncementsForSymbols(h.env, '2026-12-22', ['2314']),
    )
    h.env.MARKET_DB.prepare = origPrepare
    assert.equal(expiredCheck.result.has('2314'), true)
    const production = new DatabaseSync(':memory:')
    production.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
    const plan = production.prepare('EXPLAIN QUERY PLAN ' + seen[0]).all('s', 'd', '2314') as any[]
    production.close()
    assert.ok(plan.some((r) => /USING INDEX.*source=\?/.test(r.detail)), JSON.stringify(plan))
    assert.equal(plan.some((r) => /\bSCAN\b/.test(r.detail)), false, JSON.stringify(plan))

    // Day 1 past termination (2026-12-22): poll twice + EOD -> 1 manual alert, 0 retries, position intact
    h.ports.nowMs = Date.parse('2026-12-22T09:05:00+08:00')
    const d1a = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    const d1b = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    h.ports.nowMs = Date.parse('2026-12-22T13:20:00+08:00')
    const d1eod = await withPaperExecutionScope(h.ports, () => runEODExit(h.env))

    const manualAlertsD1 = [...d1a.notifications, ...d1b.notifications, ...d1eod.notifications]
      .filter((n) => n.message.includes('已終止交易、系統賣不掉，請人工處理'))
    assert.equal(manualAlertsD1.length, 1, 'must send exactly ONE manual-intervention alert')

    // Day 2 past termination (2026-12-23): even if a stale quote somehow appeared, NO retries and NO repeat alert!
    h.ports.fetchFrozen = async () => {
      const books = { '2314': h.makeBook('2314', 20, 20, h.ports.nowMs) }
      return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
    }
    h.ports.nowMs = Date.parse('2026-12-23T09:05:00+08:00')
    const d2a = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    h.ports.nowMs = Date.parse('2026-12-23T13:20:00+08:00')
    const d2eod = await withPaperExecutionScope(h.ports, () => runEODExit(h.env))

    const manualAlertsD2 = [...d2a.notifications, ...d2eod.notifications]
      .filter((n) => n.message.includes('已終止交易、系統賣不掉，請人工處理'))
    assert.equal(manualAlertsD2.length, 0, 'manual-intervention alert must NOT repeat on subsequent days')

    // Zero sell orders, zero unsellable retry events, position row stays intact for holdings page!
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314'").get() as any).n, 0)
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='delisting_forced_exit_unsellable'").get() as any).n, 0)
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='delisting_terminated_manual_intervention'").get() as any).n, 1)
    const held = h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE account_id=1 AND symbol='2314' AND shares>0").get() as any
    assert.equal(held?.shares, 2000, 'terminated unsold position must remain intact and visible on holdings page')
  } finally { h.close() }
})

test('SA #3: undecided OTC notice temporarily buy-blocks without auto-sell, auto-lifts on transfer, or upgrades cleanly on confirmation', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.seedPosition('6488', '環球晶', 1000, 350)
    h.seedFreshOfficial('2026-11-10')
    h.seedFreshOfficial('2026-11-11')
    h.seedFreshOfficial('2026-11-12')

    const subject = '公告環球晶圓（股票代號：6488）自115年12月21日起終止櫃檯買賣。'
    let feedRows: any[] = [
      notice('6488', 'otc', subject, {
        classification: 'ambiguous_notify_only',
        classification_reason: 'otc_transfer_registry_unavailable',
      }),
      notice('2314', 'sii', LISTED_SUBJECT),
    ]
    h.ports.fetchFrozen = async (input) => {
      if (String(input).includes('/finlab/delisting-announcements')) {
        return Response.json({ announcements: feedRows })
      }
      const books = { '6488': h.makeBook('6488', 350, 350, h.ports.nowMs) }
      return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
    }

    // Day 1: undecided OTC announcement -> temporarily buy-blocked, NOT auto-sold, held user notified
    const r1 = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(r1.result.ok, true)
    assert.ok(r1.notifications.some((n) => n.message.includes('6488') && n.message.includes('暫時擋買') && n.message.includes('不會自動賣出')))

    const bucketsDay1 = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsDay1.result.hardBlockedSymbols.has('6488'), true, 'undecided OTC notice must temporarily buy-block')
    const activeDay1 = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(activeDay1.result.has('6488'), false, 'undecided OTC notice must NOT enter auto-sell list')

    // Next morning: intraday poll MUST NOT auto-sell 6488
    h.ports.nowMs = Date.parse('2026-11-11T09:05:00+08:00')
    await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    assert.equal((h.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='6488'").get() as any).shares, 1000, 'undecided OTC notice must NOT be auto-sold')

    // Day 2: resolved as OTC -> TWSE transfer -> buy-block automatically lifted!
    feedRows = [
      notice('6488', 'otc', subject, {
        classification: 'excluded_transfer',
        classification_reason: 'otc_to_twse_transfer_registry',
      }),
      notice('2314', 'sii', LISTED_SUBJECT),
    ]
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-11'))
    const bucketsDay2 = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsDay2.result.hardBlockedSymbols.has('6488'), false, 'OTC->TWSE transfer resolution must automatically lift temporary buy-block')
    assert.equal(bucketsDay2.result.hardBlockedSymbols.has('2314'), true, 'unrelated confirmed delisting remains blocked')

    // Separate scenario: undecided OTC -> next day confirmed_delisting -> upgrades cleanly to buy-block + auto-sell!
    feedRows = [
      notice('5371', 'otc', '公告某公司（股票代號：5371）因申請股票上市，自115年12月21日起終止上櫃。'),
      notice('2314', 'sii', LISTED_SUBJECT),
    ]
    h.seedPosition('5371', '中光電', 1000, 80)
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-11'))
    const bucketsPending5371 = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-12', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsPending5371.result.hardBlockedSymbols.has('5371'), true, 'ambiguous OTC wording temporarily buy-blocks')
    assert.equal((await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-12'))).result.has('5371'), false)

    // Confirmed delisting arrives next day -> upgrades in place to confirmed_delisting (buy-blocked + auto-sell)
    feedRows = [
      notice('5371', 'otc', '公告某公司（股票代號：5371）自115年12月21日起終止櫃檯買賣。'),
      notice('2314', 'sii', LISTED_SUBJECT),
    ]
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-12'))
    const bucketsConfirmed5371 = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-12', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsConfirmed5371.result.hardBlockedSymbols.has('5371'), true)
    assert.equal((await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-12'))).result.has('5371'), true)
  } finally { h.close() }
})

const LAMP_RISK: any = {
  halt: false, forceLiquidate: false, deRiskExistingPositions: true,
  targetExposurePct: 0.5, maxPositionPct: 0.2, marketRiskLevel: 'red',
  buyConfThreshold: 0.65, sellConfThreshold: 0.55,
}
const booksPort = (h: ReturnType<typeof createDelistingHarness>, prices: Record<string, number>, locked: string[] = []) => async () => {
  const books = Object.fromEntries(Object.entries(prices).map(([s, p]) => [s,
    { ...h.makeBook(s, locked.includes(s) ? p * 0.9 : p, p, h.ports.nowMs, locked.includes(s)), low: p * 0.89 }]))
  return Response.json({ status: 'ok', data: books, orderbooks: books, quotes: books, snapshots: books })
}
const sharesOf = (h: ReturnType<typeof createDelistingHarness>, symbol: string) =>
  Number((h.sqls.paper.prepare('SELECT shares FROM paper_positions WHERE symbol=?').get(symbol) as any)?.shares ?? 0)

test('CR r2 F1: the lamp counts a delisting holding as sold only once it really sold', async () => {
  // NAV 1,000,000 with 700,000 held and a 50% lamp. Selling the 300,000 delisting holding alone reaches the target.
  for (const locked of [false, true]) {
    const h = createDelistingHarness('2026-11-11', '09:05:00')
    try {
      h.sqls.paper.prepare('UPDATE paper_accounts SET cash=300000 WHERE id=1').run()
      h.seedPosition('2314', '台揚', 15000, 20)
      h.seedPosition('0050', '台灣50', 2000, 180)
      h.seedPosition('5371', '中光電', 500, 80)
      h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
      h.seedFreshOfficial('2026-11-11')
      h.ports.fetchFrozen = booksPort(h, { '2314': 20, '0050': 180, '5371': 80 }, locked ? ['2314'] : [])
      await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, LAMP_RISK))
      const others = sharesOf(h, '0050') * 180 + sharesOf(h, '5371') * 80
      if (locked) {
        assert.equal(sharesOf(h, '2314'), 15000)
        assert.ok(others < 400000, 'an unsellable delisting holding does not excuse the others')
      } else {
        assert.equal(sharesOf(h, '2314'), 0)
        assert.equal(others, 400000, 'the others must not be cut again for the same excess')
      }
    } finally { h.close() }
  }
})

test('CR r2 F2: a postponed delisting keeps selling until the new date; an earlier new date stops it', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedFreshOfficial('2026-11-11')
    let rows: any[] = [
      notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-09', termination_date: '2026-11-20' }),
      notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-05', termination_date: '2026-11-10' }),
    ]
    h.ports.fetchFrozen = async (input) => String(input).includes('/finlab/')
      ? Response.json({ announcements: rows }) : booksPort(h, { '2314': 20 })()
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    const run = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    assert.equal(run.notifications.some((n) => n.message.includes('已終止交易')), false)
    assert.equal(sharesOf(h, '2314'), 0)

    h.sqls.market.prepare('DELETE FROM canonical_trading_restrictions').run()
    rows = [
      notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-09', termination_date: '2026-11-10' }),
      notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-05', termination_date: '2026-11-20' }),
    ]
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    const active = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    const expired = await withPaperExecutionScope(h.ports, () => loadExpiredDelistingAnnouncementsForSymbols(h.env, '2026-11-11', ['2314']))
    assert.deepEqual([active.result.has('2314'), expired.result.has('2314')], [false, true])
  } finally { h.close() }
})

test('CR r2 F3: two rows for one notice give one stable decision', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    let rows: any[] = []
    h.ports.fetchFrozen = async () => Response.json({ announcements: rows })
    const refresh = () => withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    const active = async () => (await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))).result
    // The same notice also names the code in a row that only changes its trading method.
    const own = notice('2314', 'sii', LISTED_SUBJECT)
    const other = notice('2314', 'sii', '台揚（公司代號：2314）變更交易方法。')
    rows = [own, other]
    await refresh(); await refresh()
    assert.equal((await active()).has('2314'), true)
    // A corrected date for the same notice: the later date wins whatever the order.
    for (const pair of [['2026-12-21', '2026-12-10'], ['2026-12-10', '2026-12-21']]) {
      rows = pair.map((d) => notice('2314', 'sii', LISTED_SUBJECT, { termination_date: d }))
      await refresh()
      assert.equal((await active()).get('2314')?.terminationDate, '2026-12-21')
    }
    // One row says transfer: never sell.
    rows = [notice('6488', 'otc', '公告（股票代號：6488）終止櫃檯買賣。'),
      notice('6488', 'otc', '公告（股票代號：6488）上櫃轉上市。'), own]
    await refresh(); await refresh()
    assert.equal((await active()).has('6488'), false)
  } finally { h.close() }
})

test('CR r2 F4 (updated per SA 12/29 2-case rule): revocation wording pauses auto-sell while preserving buy-block and earlier row', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    let rows: any[] = [notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-05' })]
    h.ports.fetchFrozen = async () => Response.json({ announcements: rows })
    const refresh = () => withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    await refresh()
    rows = [notice('2314', 'sii', '台揚（公司代號：2314）撤銷原公告終止上市。'), ...rows]
    await refresh(); await refresh()
    const active = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(active.result.has('2314'), false, 'latest ambiguous revoke notice must pause auto-sell')
    const buckets = await withPaperExecutionScope(h.ports, () => loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }))
    assert.equal(buckets.result.hardBlockedSymbols.has('2314'), true, 'SA 12/29: revocation wording must NOT auto-lift buy-block')
    const priorRow = h.sqls.market.prepare(
      "SELECT active FROM canonical_trading_restrictions WHERE symbol='2314' AND source_date='2026-11-05' AND restriction_type='delisting'",
    ).get() as any
    assert.equal(priorRow?.active, 1, 'earlier confirmed delisting row must remain preserved')
  } finally { h.close() }
})

test('CR r2 F5: with auto-sell off, the evening notice does not promise a sale', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.kvs.set('trading:config', JSON.stringify({ ...JSON.parse(h.kvs.get('trading:config')!), delistingAutoSell: { enabled: false } }))
    invalidateConfigCache()
    h.ports.fetchFrozen = async () => Response.json({ announcements: [notice('2314', 'sii', LISTED_SUBJECT)] })
    const run = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(run.notifications.length, 1)
    assert.match(run.notifications[0].message, /自動賣開關已關閉/)
    assert.doesNotMatch(run.notifications[0].message, /全數自動賣出/)
  } finally { invalidateConfigCache(); h.close() }
})

test('CR r2 F6: a failed read of the current rows fails the refresh instead of losing a confirmed notice', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    const subject = '公告（股票代號：6488）終止櫃檯買賣。'
    let rows: any[] = [notice('6488', 'otc', subject)]
    h.ports.fetchFrozen = async () => Response.json({ announcements: rows })
    const refresh = () => withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    await refresh()
    rows = [notice('6488', 'otc', subject, { classification: 'ambiguous_notify_only', classification_reason: 'otc_transfer_registry_unavailable' })]
    const prepare = h.env.MARKET_DB.prepare.bind(h.env.MARKET_DB)
    h.env.MARKET_DB.prepare = (sql: string) => {
      if (/SELECT[\s\S]*canonical_trading_restrictions/.test(sql)) throw new Error('D1 overloaded')
      return prepare(sql)
    }
    const run = await refresh()
    h.env.MARKET_DB.prepare = prepare
    assert.equal(run.result.ok, false)
    const active = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(active.result.has('6488'), true)
  } finally { h.close() }
})

test('CR r2 F7: a terminated holding nobody can price does not switch off the lamp for the others', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.sqls.paper.prepare('UPDATE paper_accounts SET cash=100000 WHERE id=1').run()
    h.sqls.market.prepare("DELETE FROM stock_prices WHERE stock_id=1").run()
    h.sqls.market.prepare("DELETE FROM canonical_market_daily WHERE stock_id='2314'").run()
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedPosition('0050', '台灣50', 2000, 180)
    h.seedDelistingRow('2314', '2026-10-01', '2026-11-06')
    h.sqls.market.prepare("UPDATE canonical_trading_restrictions SET end_date='2026-11-06'").run()
    h.seedFreshOfficial('2026-11-11')
    h.ports.fetchFrozen = booksPort(h, { '0050': 180 })
    const run = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, LAMP_RISK))
    assert.equal(sharesOf(h, '2314'), 2000)
    const tried = h.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE symbol='0050'").all() as any[]
    assert.ok(sharesOf(h, '0050') < 2000 || tried.some((r) => /PortfolioRisk/.test(r.detail_json)), 'the lamp still cuts the quoted holding')
    assert.deepEqual([run.result.status, run.result.missing_symbols], ['ok', []])
  } finally { h.close() }
})

test('CR r2 F1/F7: the closing exit run counts delisting sales first and ignores a terminated holding', async () => {
  for (const state of ['due', 'terminated'] as const) {
    const h = createDelistingHarness('2026-11-11', '13:20:00')
    try {
      const red = fixtureQuality('2026-11-10', 78, 30000, 30000, undefined, {
        date: '2026-11-10', vix: 40, twiiClose: 30000, twiiVol20: 40, twiiBias: -10,
        foreignConsecutiveSell: 10, foreignNet5d: -500, marginRatio: 4.5, adlTrend: 'down', bullAlignmentPct: 10,
      })
      h.sqls.core.prepare(
        'INSERT OR REPLACE INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)',
      ).run('2026-11-10', red.schema_version, red.status, 78, 78, red.json, red.checksum, '2026-11-10T14:00:00Z')
      h.sqls.core.prepare("INSERT OR REPLACE INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-11-10', 30000, 78, 'red')").run()
      h.sqls.core.prepare("INSERT OR REPLACE INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-11-09', 30000, 78, 'red')").run()
      h.sqls.market.prepare("INSERT OR REPLACE INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-11-10',.3,10)").run()
      h.sqls.market.prepare(
        "INSERT OR REPLACE INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-11-10','market-regime-factor-packet-v1',78,'red','[]','{}','{}','{}','{}','{}','2026-11-10T14:00:00Z')",
      ).run()
      const regime: any = buildMarketRegimeState({ label: 'bull_market', runDate: '2026-11-10', computedAt: '2026-11-10T14:00:00Z' })
      regime.regime_evidence = { ...regime.regime_evidence, hmm_provenance: fixtureProvenance('2026-11-10', red.checksum) }
      h.kvs.set('market_regime_state', JSON.stringify(regime))
      const cfg = JSON.parse(h.kvs.get('trading:config')!)
      h.kvs.set('trading:config', JSON.stringify({ ...cfg, circuit: { ...cfg.circuit, positionScales: { highVol: 0.7, severeHighVol: 0.6, momentumZone: { RED: 0.5, YELLOW: 0.8 } } } }))
      h.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE, portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, redTargetExposure: 0.4, regimeConfirmSessions: 1 } }))
      invalidateConfigCache()
      h.sqls.paper.prepare('UPDATE paper_accounts SET cash=0 WHERE id=1').run()
      h.seedPosition('0050', '台灣50', 2000, 180)
      // NAV 900,000 and a 40% lamp: selling the 540,000 delisting holding alone reaches the target.
      h.seedPosition('2314', '台揚', 27000, 20)
      h.seedDelistingRow('2314', '2026-11-06', state === 'due' ? '2026-12-21' : '2026-11-10')
      h.sqls.market.prepare("UPDATE canonical_trading_restrictions SET end_date=json_extract(lineage_json,'$.termination_date')").run()
      h.seedFreshOfficial('2026-11-11')
      const books = booksPort(h, state === 'due' ? { '2314': 20, '0050': 180 } : { '0050': 180 })
      h.ports.fetchFrozen = async (input) => /\/quotes|snapshot/.test(String(input)) ? Response.json({ data: {} }) : books()
      const run = await withPaperExecutionScope(h.ports, () => runEODExit(h.env))
      if (state === 'due') {
        assert.equal(sharesOf(h, '2314'), 0)
        assert.equal(sharesOf(h, '0050'), 2000, 'the others must not be cut again for the same excess')
      } else {
        assert.equal(sharesOf(h, '2314'), 27000)
        assert.equal(run.notifications.filter((n) => n.message.includes('請人工處理')).length, 1)
        assert.equal(sharesOf(h, '0050'), 800, 'the lamp still cuts the quoted holding to 40%')
      }
    } finally { h.close() }
  }
})

test('CR r2 F2: a notice reissued today does not restart the wait, and a later buy of a relisted code is not terminated', async () => {
  const h = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedPosition('0050', '台灣50', 2000, 180, '2026-11-09')
    h.seedDelistingRow('2314', '2026-11-09', '2026-11-20')
    h.seedDelistingRow('2314', '2026-11-11', '2026-12-21')
    h.seedDelistingRow('0050', '2026-10-01', '2026-11-06')
    h.sqls.market.prepare("UPDATE canonical_trading_restrictions SET end_date=json_extract(lineage_json,'$.termination_date')").run()
    h.seedFreshOfficial('2026-11-11')
    h.ports.fetchFrozen = booksPort(h, { '2314': 20, '0050': 180 })
    const run = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    assert.equal(sharesOf(h, '2314'), 0)
    assert.equal(run.notifications.some((n) => n.message.includes('請人工處理')), false)
  } finally { h.close() }
})

test('CR r3: the end-of-day exit alone reports a malformed switch, even after a source-failure alert that day', async () => {
  const h = createDelistingHarness('2026-11-11', '13:20:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    h.seedFreshOfficial('2026-11-11')
    h.kvs.set('trading:config', JSON.stringify({ ...JSON.parse(h.kvs.get('trading:config')!), delistingAutoSell: { enabled: 'false' } }))
    invalidateConfigCache()
    h.ports.fetchFrozen = booksPort(h, { '2314': 20 })
    const run = await withPaperExecutionScope(h.ports, async () => {
      await notifyDelistingSourceFailureOnce(h.env, '2026-11-11', 'http_502')
      await runEODExit(h.env)
    })
    assert.equal(run.notifications.filter((n) => n.message.includes('下市自動賣開關格式異常')).length, 1)
    assert.equal(sharesOf(h, '2314'), 2000)
  } finally { invalidateConfigCache(); h.close() }
})

test('SA #2 (r2): malformed delistingAutoSell pauses auto-sell, sends same-day alert once, keeps buy-block; unreadable config defaults to auto-sell', async () => {
  for (const malformedValue of [{ enabled: 'false' }, 'false'] as any[]) {
    const h = createDelistingHarness('2026-11-10', '18:15:00')
    try {
      h.seedPosition('2314', '台揚', 2000, 20)
      h.seedFreshOfficial('2026-11-10')
      h.seedFreshOfficial('2026-11-11')
      const rawCfg = JSON.parse(h.kvs.get('trading:config')!)
      h.kvs.set('trading:config', JSON.stringify({ ...rawCfg, delistingAutoSell: malformedValue }))
      invalidateConfigCache()

      h.ports.fetchFrozen = async (input) => String(input).includes('/finlab/')
        ? Response.json({ announcements: [notice('2314', 'sii', LISTED_SUBJECT)] })
        : booksPort(h, { '2314': 20 })()

      // Evening refresh: buy-block still applies, sends 1 same-day malformed alert (deduped on 2nd run), notice does NOT promise auto-sell
      const ev1 = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
      const ev2 = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
      assert.equal(ev1.result.ok, true)
      const evMalformedAlerts = [...ev1.notifications, ...ev2.notifications].filter((n) => n.message.includes('下市自動賣開關格式異常'))
      assert.equal(evMalformedAlerts.length, 1, 'same-day malformed alert must fire once on announcement day')
      const evAnnounced = ev1.notifications.find((n) => n.message.includes('持股下市公告'))
      assert.ok(evAnnounced, 'announced alert must still fire')
      assert.match(evAnnounced!.message, /自動賣開關格式異常/)
      assert.doesNotMatch(evAnnounced!.message, /全數自動賣出/)

      // Buy-block still applies on next trading day
      const buckets = await withPaperExecutionScope(h.ports, () =>
        loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }),
      )
      assert.equal(buckets.result.hardBlockedSymbols.has('2314'), true, 'malformed toggle must STILL buy-block')

      // Next trading day: repeated intraday polls + EOD do NOT auto-sell and emit 1 malformed alert for 2026-11-11
      h.ports.nowMs = Date.parse('2026-11-11T09:05:00+08:00')
      const p1 = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
      const p2 = await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
      h.ports.nowMs = Date.parse('2026-11-11T13:20:00+08:00')
      const eod = await withPaperExecutionScope(h.ports, () => runEODExit(h.env))
      assert.equal(sharesOf(h, '2314'), 2000, 'malformed toggle must NOT auto-sell')
      assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314' AND side='sell'").get() as any).n, 0)
      const d1MalformedAlerts = [...p1.notifications, ...p2.notifications, ...eod.notifications]
        .filter((n) => n.message.includes('下市自動賣開關格式異常'))
      assert.equal(d1MalformedAlerts.length, 1, 'same-day malformed alert must fire once across intraday + EOD')
    } finally { invalidateConfigCache(); h.close() }
  }

  // Whole trading:config unreadable during refresh -> defaults to auto-sell (no malformed alert)
  const hUnreadable = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    hUnreadable.seedPosition('2314', '台揚', 2000, 20)
    hUnreadable.kvs.delete('trading:config')
    invalidateConfigCache()
    hUnreadable.ports.fetchFrozen = async () => Response.json({ announcements: [notice('2314', 'sii', LISTED_SUBJECT)] })
    const run = await withPaperExecutionScope(hUnreadable.ports, () => refreshDelistingAnnouncements(hUnreadable.env, '2026-11-10'))
    assert.equal(run.result.ok, true)
    assert.equal(run.notifications.some((n) => n.message.includes('下市自動賣開關格式異常')), false)
    const announced = run.notifications.find((n) => n.message.includes('持股下市公告'))
    assert.ok(announced)
    assert.match(announced!.message, /全數自動賣出/)
  } finally { invalidateConfigCache(); hUnreadable.close() }
})

test('SA #3 (r2): prior-evening and intraday fallback alerts include announcement subject and planned sell date (respecting weekends/holidays)', async () => {
  // 1. Prior-evening on Fri 2026-11-13 with Mon 2026-11-16 holiday -> planned sell date 2026-11-17
  const h = createDelistingHarness('2026-11-13', '18:15:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.kvs.set('holiday:2026-11-16', '1')
    const customSubject = '公告台揚（公司代號：2314）普通股自115年12月21日起終止上市日期。'
    h.ports.fetchFrozen = async () => Response.json({
      announcements: [notice('2314', 'sii', customSubject, { announcement_date: '2026-11-13', termination_date: '2026-12-21' })],
    })
    const run = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-13'))
    assert.equal(run.notifications.length, 1)
    assert.ok(run.notifications[0].message.includes(customSubject), 'prior-evening alert must include announcement subject')
    assert.ok(run.notifications[0].message.includes('預計賣出日 2026-11-17'), 'prior-evening alert must include planned sell date skipping weekend+holiday')
  } finally { h.close() }

  // 2. Intraday fallback alert when evening notice was not yet sent -> also includes subject and planned sell date
  const hIntraday = createDelistingHarness('2026-11-11', '09:05:00')
  try {
    hIntraday.seedPosition('2314', '台揚', 2000, 20)
    hIntraday.seedDelistingRow('2314', '2026-11-10', '2026-12-21')
    hIntraday.seedFreshOfficial('2026-11-11')
    hIntraday.ports.fetchFrozen = booksPort(hIntraday, { '2314': 20 })
    const run = await withPaperExecutionScope(hIntraday.ports, () => pollIntradayStopLoss(hIntraday.env, GREEN_RISK))
    const announced = run.notifications.find((n) => n.message.includes('持股下市公告'))
    assert.ok(announced, 'intraday fallback announced alert should fire when evening notice was absent')
    assert.ok(announced!.message.includes('主旨：'), 'intraday fallback announced alert must include subject')
    assert.ok(announced!.message.includes('預計賣出日 2026-11-11'), 'intraday fallback announced alert must include planned sell date')
  } finally { hIntraday.close() }
})

test('SA 12/29 (2-case rule + CR r5 必修 3 & 4): ambiguous delisting+revoke keeps buy-block, pauses auto-sell (intraday+EOD), resumes on newer confirmed notice, stops daily reminders on newer confirmed notice or past termination, and uses 7-day TTL', async () => {
  // Part A: Standalone ambiguous delisting+revoke notice on a held LISTED stock
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    h.seedPosition('2314', '台揚', 2000, 20)
    h.seedFreshOfficial('2026-11-10')
    h.seedFreshOfficial('2026-11-11')
    h.seedFreshOfficial('2026-11-12')

    const putTtls = new Map<string, number | undefined>()
    const origKvPut = h.env.KV.put.bind(h.env.KV)
    h.env.KV.put = async (key: string, value: string, opts?: { expirationTtl?: number }) => {
      putTtls.set(key, opts?.expirationTtl)
      return origKvPut(key, value, opts as any)
    }

    const ambiguousSubject = '公告台揚（公司代號：2314）終止上市案，經股東臨時會決議取消。'
    let feedRows: any[] = [notice('2314', 'sii', ambiguousSubject, { announcement_date: '2026-11-10', termination_date: '2026-12-21' })]
    h.ports.fetchFrozen = async (input) => String(input).includes('/finlab/')
      ? Response.json({ announcements: feedRows })
      : booksPort(h, { '2314': 20 })()

    // Day 1 (2026-11-10): repeated refreshes notify ONCE with 7-day dedup TTL, keep buy-block, NOT auto-sell eligible
    const d1a = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    const d1b = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
    assert.equal(d1a.result.ok, true)
    assert.equal(d1a.result.confirmedCount, 0)
    assert.equal(d1a.result.ambiguousCount, 1)
    const d1Alerts = [...d1a.notifications, ...d1b.notifications].filter((n) => n.message.includes('2314') && n.message.includes('維持擋買'))
    assert.equal(d1Alerts.length, 1, 'Day 1 ambiguous alert must fire once and dedup within the same day')
    assert.equal(
      putTtls.get(`${DELISTING_NOTIFY_DEDUP_PREFIX}2314:ambiguous_or_excluded:2026-11-10`),
      DELISTING_NOTIFY_TTL_SECONDS,
      'daily reminder dedup key must use 7-day TTL (7 * 86400)',
    )

    const bucketsD1 = await withPaperExecutionScope(h.ports, () =>
      loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsD1.result.hardBlockedSymbols.has('2314'), true, 'ambiguous notice must keep buy-block active')
    const activeD1 = await withPaperExecutionScope(h.ports, () => loadActiveDelistingAnnouncements(h.env, '2026-11-11'))
    assert.equal(activeD1.result.has('2314'), false, 'ambiguous notice must NOT enter confirmed auto-sell list')

    // Day 2 (2026-11-11): intraday + EOD MUST NOT auto-sell; daily refresh sends Day 2 reminder once
    h.ports.nowMs = Date.parse('2026-11-11T09:05:00+08:00')
    await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
    h.ports.nowMs = Date.parse('2026-11-11T13:20:00+08:00')
    await withPaperExecutionScope(h.ports, () => runEODExit(h.env))
    assert.equal(sharesOf(h, '2314'), 2000, 'ambiguous held position must NOT be auto-sold')
    assert.equal((h.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314' AND side='sell'").get() as any).n, 0)

    const d2a = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-11'))
    const d2b = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-11'))
    const d2Alerts = [...d2a.notifications, ...d2b.notifications].filter((n) => n.message.includes('2314') && n.message.includes('維持擋買'))
    assert.equal(d2Alerts.length, 1, 'ambiguous notice must remind once per trading day until resolved')

    // Day 3 (2026-11-12): a newer CONFIRMED delisting arrives -> stops old daily reminder & sends confirmed notice
    feedRows = [
      ...feedRows,
      notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-12', termination_date: '2026-12-21' }),
    ]
    const d3 = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-12'))
    assert.equal(
      d3.notifications.filter((n) => n.message.includes('維持擋買')).length,
      0,
      'daily ambiguous reminder must stop once a newer confirmed delisting arrives',
    )
    assert.equal(
      d3.notifications.filter((n) => n.message.includes('持股下市公告')).length,
      1,
      'newer confirmed delisting must emit confirmed announcement notice',
    )
  } finally { h.close() }

  // Part B (必修 3): Earlier confirmed delisting + later ambiguous notice -> pauses auto-sell (intraday & EOD),
  // keeps earlier row & buy-block, avoids contradictory evening notice, and resumes once a newer confirmed notice arrives.
  for (const resumeVia of ['intraday', 'eod'] as const) {
    const hPrior = createDelistingHarness('2026-11-10', '18:15:00')
    try {
      hPrior.seedPosition('2314', '台揚', 2000, 20)
      hPrior.seedFreshOfficial('2026-11-11')
      hPrior.seedFreshOfficial('2026-11-12')
      hPrior.seedFreshOfficial('2026-11-13')

      // Both earlier confirmed (11/05) and newer ambiguous (11/10) appear together in refresh
      let rows: any[] = [
        notice('2314', 'sii', '公告台揚（公司代號：2314）終止上市案，經股東臨時會決議取消。', { announcement_date: '2026-11-10', termination_date: '2026-12-21' }),
        notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-05', termination_date: '2026-12-21' }),
      ]
      hPrior.ports.fetchFrozen = async (input) => String(input).includes('/finlab/')
        ? Response.json({ announcements: rows })
        : booksPort(hPrior, { '2314': 20 })()

      const rPause = await withPaperExecutionScope(hPrior.ports, () => refreshDelistingAnnouncements(hPrior.env, '2026-11-10'))
      assert.equal(rPause.result.ok, true)
      // Must NOT send contradictory "planned auto-sell" notice when paused by newer ambiguous notice!
      assert.equal(
        rPause.notifications.filter((n) => n.message.includes('持股下市公告')).length,
        0,
        'must not send contradictory auto-sell notice when latest notice is ambiguous',
      )
      assert.equal(
        rPause.notifications.filter((n) => n.message.includes('2314') && n.message.includes('已暫停自動賣出') && n.message.includes('系統不會自動賣出')).length,
        1,
        'ambiguous notice must explain buy-block kept and auto-sell paused',
      )

      // Earlier confirmed row is still preserved (active=1), buy-block active, but auto-sell list PAUSED
      const priorRow = hPrior.sqls.market.prepare(
        "SELECT active FROM canonical_trading_restrictions WHERE symbol='2314' AND source_date='2026-11-05' AND restriction_type='delisting'",
      ).get() as any
      assert.equal(priorRow?.active, 1, 'earlier confirmed delisting row must NOT be cancelled')
      const bucketsPaused = await withPaperExecutionScope(hPrior.ports, () =>
        loadTradingRestrictionBuckets(hPrior.env, '2026-11-11', { refreshOfficialIfStale: false }),
      )
      assert.equal(bucketsPaused.result.hardBlockedSymbols.has('2314'), true, 'buy-block must remain active while paused')
      const activePaused = await withPaperExecutionScope(hPrior.ports, () => loadActiveDelistingAnnouncements(hPrior.env, '2026-11-11'))
      assert.equal(activePaused.result.has('2314'), false, 'auto-sell must be paused when latest notice is ambiguous')

      // Next morning (2026-11-11): BOTH intraday and EOD must NOT sell while paused
      hPrior.ports.nowMs = Date.parse('2026-11-11T09:05:00+08:00')
      await withPaperExecutionScope(hPrior.ports, () => pollIntradayStopLoss(hPrior.env, GREEN_RISK))
      hPrior.ports.nowMs = Date.parse('2026-11-11T13:20:00+08:00')
      await withPaperExecutionScope(hPrior.ports, () => runEODExit(hPrior.env))
      assert.equal(sharesOf(hPrior, '2314'), 2000, 'paused holding must NOT be sold intraday or EOD')
      assert.equal((hPrior.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2314' AND side='sell'").get() as any).n, 0)

      // Day 3 (2026-11-12): a NEW confirmed delisting arrives -> stops ambiguous reminder and resumes auto-sell!
      rows = [
        notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-12', termination_date: '2026-12-21' }),
        ...rows,
      ]
      const rResume = await withPaperExecutionScope(hPrior.ports, () => refreshDelistingAnnouncements(hPrior.env, '2026-11-12'))
      assert.equal(rResume.notifications.filter((n) => n.message.includes('維持擋買')).length, 0)
      assert.equal(rResume.notifications.filter((n) => n.message.includes('持股下市公告')).length, 1)

      const activeResumed = await withPaperExecutionScope(hPrior.ports, () => loadActiveDelistingAnnouncements(hPrior.env, '2026-11-13'))
      assert.equal(activeResumed.result.has('2314'), true, 'newer confirmed delisting must resume auto-sell')
      assert.equal(activeResumed.result.get('2314')?.announcementDate, '2026-11-12')

      // Day 4 (2026-11-13): sells 100% via intraday or EOD!
      if (resumeVia === 'intraday') {
        hPrior.ports.nowMs = Date.parse('2026-11-13T09:05:00+08:00')
        await withPaperExecutionScope(hPrior.ports, () => pollIntradayStopLoss(hPrior.env, GREEN_RISK))
      } else {
        hPrior.ports.nowMs = Date.parse('2026-11-13T13:20:00+08:00')
        await withPaperExecutionScope(hPrior.ports, () => runEODExit(hPrior.env))
      }
      assert.equal(sharesOf(hPrior, '2314'), 0, `resumed confirmed delisting must sell 100% via ${resumeVia}`)
    } finally { hPrior.close() }
  }

  // Part C (CR r6 必修 2 + SA 12/30 (a)): Ambiguous delisting+revoke stores end_date=NULL so buy-block NEVER
  // auto-lifts after terminationDate passes, AND daily reminders keep firing every trading day even past
  // terminationDate or after an unrelated later notice (until manually cleared or superseded by a newer confirmed delisting).
  const hTerm = createDelistingHarness('2026-11-11', '18:15:00')
  try {
    hTerm.seedPosition('2314', '台揚', 2000, 20)
    hTerm.seedFreshOfficial('2026-11-11')
    hTerm.seedFreshOfficial('2026-11-12')
    hTerm.seedFreshOfficial('2026-11-13')
    let rows: any[] = [
      notice('2314', 'sii', '公告台揚（公司代號：2314）終止上市案，經股東臨時會決議取消。', {
        announcement_date: '2026-11-10',
        termination_date: '2026-11-11',
      }),
    ]
    hTerm.ports.fetchFrozen = async () => Response.json({ announcements: rows })

    const onTermDay = await withPaperExecutionScope(hTerm.ports, () => refreshDelistingAnnouncements(hTerm.env, '2026-11-11'))
    assert.equal(
      onTermDay.notifications.filter((n) => n.message.includes('2314') && n.message.includes('維持擋買')).length,
      1,
      'daily reminder must fire on terminationDate itself',
    )
    const storedRow = hTerm.sqls.market.prepare(
      "SELECT end_date, active FROM canonical_trading_restrictions WHERE symbol='2314' AND source='finlab.delisting_announcements'",
    ).get() as { end_date: string | null; active: number } | undefined
    assert.equal(storedRow?.active, 1)
    assert.equal(storedRow?.end_date, null, 'CR r6 必修 2: ambiguous revoke end_date must be NULL (never auto-lifts)')

    // Day after terminationDate: buy-block MUST remain active AND daily reminder MUST continue!
    const afterTermDay = await withPaperExecutionScope(hTerm.ports, () => refreshDelistingAnnouncements(hTerm.env, '2026-11-12'))
    assert.equal(
      afterTermDay.notifications.filter((n) => n.message.includes('2314') && n.message.includes('維持擋買')).length,
      1,
      'SA (a): daily reminder must continue past terminationDate while buy-block is active',
    )
    const bucketsAfterTerm = await withPaperExecutionScope(
      hTerm.ports,
      () => loadTradingRestrictionBuckets(hTerm.env, '2026-11-12', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsAfterTerm.result.hardBlockedSymbols.has('2314'), true, 'CR r6 必修 2: buy-block must remain active past terminationDate')

    // Later unrelated notice arrives (恢復普通交易): buy-block and daily reminder MUST NOT stop!
    rows = [
      ...rows,
      notice('2314', 'sii', '台揚（公司代號：2314）恢復普通交易。', {
        announcement_date: '2026-11-13',
        termination_date: '2026-12-21',
      }),
    ]
    const afterUnrelated = await withPaperExecutionScope(hTerm.ports, () => refreshDelistingAnnouncements(hTerm.env, '2026-11-13'))
    assert.equal(
      afterUnrelated.notifications.filter((n) => n.message.includes('2314') && n.message.includes('維持擋買')).length,
      1,
      'SA (a): unrelated later notice must NOT stop daily ambiguous reminder',
    )
    const bucketsAfterUnrelated = await withPaperExecutionScope(
      hTerm.ports,
      () => loadTradingRestrictionBuckets(hTerm.env, '2026-11-13', { refreshOfficialIfStale: false }),
    )
    assert.equal(bucketsAfterUnrelated.result.hardBlockedSymbols.has('2314'), true, 'buy-block must remain active after unrelated notice')
  } finally { hTerm.close() }
})

test('CR r6 必修 1 & 2 end-to-end: all 5 revoke variants pause auto-sell, keep buy-block, and remind daily', async () => {
  const variants: Array<{ name: string; subject: string; termination_date: string | null }> = [
    { name: 'normal term', subject: '公告撤銷台揚（公司代號：2314）終止上市。', termination_date: '2026-12-21' },
    { name: 'missing term', subject: '公告撤銷台揚（公司代號：2314）終止上市。', termination_date: null },
    { name: 'term < ann', subject: '公告撤銷台揚（公司代號：2314）終止上市。', termination_date: '2026-11-08' },
    { name: 'revoke + rename', subject: '公告撤銷台揚（公司代號：2314）更名暨終止上市。', termination_date: '2026-12-21' },
    { name: 'revoke + transfer', subject: '公告撤銷台揚（公司代號：2314）上市轉上櫃及終止上市案。', termination_date: '2026-12-21' },
  ]
  for (const v of variants) {
    const h = createDelistingHarness('2026-11-09', '18:15:00')
    try {
      h.seedPosition('2314', '台揚', 2000, 20)
      h.seedFreshOfficial('2026-11-11')
      let feed: any[] = [
        notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-05', termination_date: '2026-12-21' }),
      ]
      h.ports.fetchFrozen = async (input: any) =>
        String(input).includes('/finlab/')
          ? Response.json({ announcements: feed })
          : booksPort(h, { '2314': 20 })()
      await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-09'))

      feed = [
        notice('2314', 'sii', v.subject, { announcement_date: '2026-11-10', termination_date: v.termination_date }),
        ...feed,
      ]
      h.ports.nowMs = Date.parse('2026-11-10T18:15:00+08:00')
      const rRev = await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))
      assert.equal(
        rRev.notifications.filter((n) => n.message.includes('2314') && n.message.includes('維持擋買')).length,
        1,
        `${v.name}: must emit ambiguous revoke warning`,
      )

      h.ports.nowMs = Date.parse('2026-11-11T09:05:00+08:00')
      await withPaperExecutionScope(h.ports, () => pollIntradayStopLoss(h.env, GREEN_RISK))
      assert.equal(sharesOf(h, '2314'), 2000, `${v.name}: must NOT auto-sell held shares`)

      const b = await withPaperExecutionScope(
        h.ports,
        () => loadTradingRestrictionBuckets(h.env, '2026-11-11', { refreshOfficialIfStale: false }),
      )
      assert.equal(b.result.hardBlockedSymbols.has('2314'), true, `${v.name}: must keep buy-block active`)
    } finally { h.close() }
  }
})

test('CR r6 mutation guard: deactivating one OTC pending row preserves all other active delisting rows AND their end_date', async () => {
  const h = createDelistingHarness('2026-11-10', '18:15:00')
  try {
    const otcSubj = '公告環球晶圓（股票代號：6488）自115年12月21日起終止櫃檯買賣。'
    let feed: any[] = [
      notice('6488', 'otc', otcSubj, { announcement_date: '2026-11-10', termination_date: '2026-12-21' }),
      notice('2314', 'sii', LISTED_SUBJECT, { announcement_date: '2026-11-05', termination_date: '2026-12-21' }),
      notice('2330', 'sii', '公告撤銷（公司代號：2330）終止上市。', { announcement_date: '2026-11-06', termination_date: '2026-12-15' }),
    ]
    h.ports.fetchFrozen = async () => Response.json({ announcements: feed })
    // Also seed a historical delisting row with an explicit earlier end_date + an unrelated official halt row
    h.seedDelistingRow('5371', '2025-01-02', '2025-02-02')
    h.sqls.market.prepare(
      "UPDATE canonical_trading_restrictions SET end_date = '2025-02-02' WHERE symbol = '5371'",
    ).run()
    h.sqls.market.prepare(
      "INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active) VALUES('0050','halted','LISTED','2026-11-01',NULL,'official.twse_halt','2026-11-01','t','u','{}',1)",
    ).run()

    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))

    // Now resolve 6488 as excluded_transfer while omitting 2314/2330/5371 from today's feed
    feed = [
      notice('6488', 'otc', otcSubj, {
        announcement_date: '2026-11-10',
        termination_date: '2026-12-21',
        classification: 'excluded_transfer',
      }),
    ]
    await withPaperExecutionScope(h.ports, () => refreshDelistingAnnouncements(h.env, '2026-11-10'))

    const rows = h.sqls.market.prepare(
      'SELECT symbol, end_date, active, source FROM canonical_trading_restrictions ORDER BY symbol',
    ).all() as Array<{ symbol: string; end_date: string | null; active: number; source: string }>
    const bySym = new Map(rows.map((r) => [r.symbol, r]))

    assert.equal(bySym.get('6488')?.active, 0, 'resolved OTC transfer must be deactivated')
    assert.equal(bySym.get('2314')?.active, 1, 'confirmed delisting row must be rewritten and kept active')
    assert.equal(bySym.get('2314')?.end_date, '2026-12-21', 'confirmed delisting row must preserve its exact end_date')
    assert.equal(bySym.get('2330')?.active, 1, 'ambiguous revoke row must be rewritten and kept active')
    assert.equal(bySym.get('2330')?.end_date, null, 'ambiguous revoke row must preserve end_date=NULL')
    assert.equal(bySym.get('5371')?.active, 1, 'historical delisting row must be rewritten and kept active')
    assert.equal(bySym.get('5371')?.end_date, '2025-02-02', 'historical delisting row must preserve its exact end_date')
    assert.equal(bySym.get('0050')?.active, 1, 'non-delisting official halt row must remain untouched')
  } finally { h.close() }
})
