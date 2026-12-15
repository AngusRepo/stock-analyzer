import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { runIntradayCheck } from './paperEntryTasks'
import { loadPendingBuySnapshot, replacePendingBuyState, type PendingBuy } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'

const DAY = '2026-09-14'
const PREV_DAY = '2026-09-11'

function buildSkipAuditFixture(opts: {
  cash: number
  minPositionValue: number
  dailyBuyLimit: number
  maxPctOfPortfolio?: number
  maxPctOfCash?: number
  price?: number
}) {
  const f = l4NativeFixture()
  const px = opts.price ?? 20
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(opts.cash, opts.cash)
  f.cfg.position.minPositionValue = opts.minPositionValue
  f.cfg.position.dailyBuyLimit = opts.dailyBuyLimit
  f.cfg.position.minCashToTrade = 100
  f.cfg.position.fillSlippageTicks = 0
  if (opts.maxPctOfCash != null) f.cfg.position.maxPctOfCash = opts.maxPctOfCash
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    position: { ...RISK_CONFIG_FIXTURE.position, maxSingleNamePct: opts.maxPctOfPortfolio ?? 1 },
    order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValuePct: 1, maxSingleOrderValue: 10_000_000 },
  }))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: .6,
    computed_at: `${PREV_DAY}T14:40:00+08:00`,
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.sqls.core.exec(
    `INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE');
     INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${PREV_DAY}',30000,10,'green'),('2026-09-10',30000,10,'green')`,
  )
  f.sqls.market.exec(
    `INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${PREV_DAY}',.6,60);
     INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
       VALUES('${PREV_DAY}','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','${PREV_DAY}T14:00:00Z');
     INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume)
       VALUES(1,'${PREV_DAY}',${px},${px},${px},${px},${px},10000000)`,
  )
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market',
    runDate: PREV_DAY,
    computedAt: `${PREV_DAY}T14:00:00Z`,
  })))
  f.seedRiskQuality(PREV_DAY)
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run('l3-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const book = {
      symbol: '2330', status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: px, price: px, open: px, high: px + 0.5, low: px - 0.5, reference_price: px, total_volume: 100000,
      bid: px - 0.05, ask: px, bid_prices: [px - 0.05, px - 0.1, px - 0.15, px - 0.2, px - 0.25],
      ask_prices: [px, px + 0.05, px + 0.1, px + 0.15, px + 0.2],
      bid_volume: 100, ask_volume: 100, bid_volumes: [100, 100, 100, 100, 100], ask_volumes: [100, 100, 100, 100, 100],
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '2330': book } })
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: book })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
    if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
    return new Response('fixture: no upstream', { status: 503 })
  }

  f.ports.nowMs = Date.parse(`${DAY}T10:00:00+08:00`)
  const pending: PendingBuy = {
    symbol: '2330', name: 'fixture', signal: 'BUY', confidence: .9,
    ml_entry_price: px, ml_stop_loss: px * 0.9, ml_target1: px * 1.1, ml_target2: px * 1.2,
    reason: 'fixture', watch_points: [], debate_verdict: 'approve', risk_pct: .1, kelly_pct: null,
  }
  return { f, pending }
}

test('Card #711 audit note: entry_below_min_position writes audit note without mutating pending state', async () => {
  // Cash=200,000 -> 5-slot target ≈ 38,720 >= minPositionValue=30,000 (passes allocator budget check).
  // Price=20 -> board lot sizes 1,000 shares (2 lots=40,000 > budget) -> txValue=20,000 < minPositionValue=30,000 -> below_min!
  const { f, pending } = buildSkipAuditFixture({
    cash: 200_000,
    minPositionValue: 30_000,
    dailyBuyLimit: 500_000,
    maxPctOfPortfolio: 0.35,
    maxPctOfCash: 1,
    price: 20,
  })
  try {
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: DAY, sourceRecoDate: PREV_DAY, status: 'ready', pendingBuys: [pending],
    }))
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))

    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n, 0)
    const events = f.sqls.paper.prepare(
      "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND reason='entry_below_min_position'",
    ).all() as Array<{ symbol: string; status: string; reason: string; detail_json: string }>
    assert.equal(events.length, 1, JSON.stringify(f.sqls.paper.prepare('SELECT status, reason, detail_json FROM paper_execution_events').all()))
    assert.equal(events[0].symbol, '2330')
    assert.equal(events[0].status, 'entry_skipped')
    assert.match(events[0].detail_json, /txValue=20000;minPosVal=30000/)

    // recordExecutionNote must NOT mutate pendingBuys state machine to terminal skipped
    const snapshot = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, DAY, { allowFallbackRecent: false }))).result
    assert.deepEqual(snapshot.pendingBuys.map((p) => p.symbol), ['2330'])
    assert.notEqual(snapshot.pendingBuys[0].execution_status, 'skipped')
  } finally {
    f.close()
  }
})

test('Card #711 audit note: entry_cash_insufficient writes audit note without mutating pending state', async () => {
  // Existing holding 2317 worth 200,000 + settledCash=20,000 -> totalPortfolio=220,000, 5-slot target ≈ 42,592,
  // clamped to available cash=20,000 -> budget=20,000.
  // Price=20 -> 1,000 shares, txValue=20,000, commission=28, totalCost=20,028 > acc.cash=20,000!
  const { f, pending } = buildSkipAuditFixture({
    cash: 20_000,
    minPositionValue: 1_000,
    dailyBuyLimit: 500_000,
    maxPctOfPortfolio: 1,
    maxPctOfCash: 1,
    price: 20,
  })
  try {
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(2,'2317','held','TWSE')")
    f.sqls.market.exec(`INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(2,'${PREV_DAY}',100,100,100,100,100,10000000)`)
    f.sqls.paper.exec(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,original_shares,initial_stop,trailing_stop,highest_since_entry)
      VALUES(1,'2317','held',2000,100,100,'2026-08-03',2000,50,50,100)`)
    const origFetch = f.ports.fetchFrozen!
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const time = new Date(f.ports.nowMs).toISOString()
      const book2317 = {
        symbol: '2317', status: 'ok', source_time: time, received_at: time, confirmed_at: time,
        quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
        last: 100, price: 100, open: 100, high: 100, low: 100, reference_price: 100, total_volume: 100000,
        bid: 99.5, ask: 100, bid_prices: [99.5, 99, 98.5, 98, 97.5], ask_prices: [100, 100.5, 101, 101.5, 102],
        bid_volume: 100, ask_volume: 100, bid_volumes: [100, 100, 100, 100, 100], ask_volumes: [100, 100, 100, 100, 100],
      }
      if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
        const res = await origFetch(input, init)
        const body = (await res.json()) as { data: Record<string, unknown> }
        if (String(init?.body ?? url).includes('2317')) body.data['2317'] = book2317
        return Response.json(body)
      }
      if (url.includes('/2317')) return Response.json({ data: book2317 })
      return origFetch(input, init)
    }

    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: DAY, sourceRecoDate: PREV_DAY, status: 'ready', pendingBuys: [pending],
    }))
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))

    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n, 0)
    const events = f.sqls.paper.prepare(
      "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND reason='entry_cash_insufficient'",
    ).all() as Array<{ symbol: string; status: string; reason: string; detail_json: string }>
    assert.equal(events.length, 1, JSON.stringify(f.sqls.paper.prepare('SELECT status, reason, detail_json FROM paper_execution_events').all()))
    assert.equal(events[0].symbol, '2330')
    assert.equal(events[0].status, 'entry_skipped')
    assert.match(events[0].detail_json, /totalCost=20028;availableCash=20000/)

    const snapshot = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, DAY, { allowFallbackRecent: false }))).result
    assert.deepEqual(snapshot.pendingBuys.map((p) => p.symbol), ['2330'])
    assert.notEqual(snapshot.pendingBuys[0].execution_status, 'skipped')
  } finally {
    f.close()
  }
})

test('Card #711 audit note: entry_daily_buy_limit writes audit note without mutating pending state', async () => {
  // Cash=500,000, dailyBuyLimit=20,000 -> budget=20,000.
  // Price=20 -> 1,000 shares, txValue=20,000, commission=28 -> totalCost=20,028 <= cash but > dailyBuyLimit=20,000!
  const { f, pending } = buildSkipAuditFixture({
    cash: 500_000,
    minPositionValue: 1_000,
    dailyBuyLimit: 20_000,
    maxPctOfPortfolio: 1,
    maxPctOfCash: 1,
    price: 20,
  })
  try {
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: DAY, sourceRecoDate: PREV_DAY, status: 'ready', pendingBuys: [pending],
    }))
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))

    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get()?.n, 0)
    const events = f.sqls.paper.prepare(
      "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND reason='entry_daily_buy_limit'",
    ).all() as Array<{ symbol: string; status: string; reason: string; detail_json: string }>
    assert.equal(events.length, 1, JSON.stringify(f.sqls.paper.prepare('SELECT status, reason, detail_json FROM paper_execution_events').all()))
    assert.equal(events[0].symbol, '2330')
    assert.equal(events[0].status, 'entry_skipped')
    assert.match(events[0].detail_json, /dailyBuyTotal=0;totalCost=20028;dailyBuyLimit=20000/)

    const snapshot = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, DAY, { allowFallbackRecent: false }))).result
    assert.deepEqual(snapshot.pendingBuys.map((p) => p.symbol), ['2330'])
    assert.notEqual(snapshot.pendingBuys[0].execution_status, 'skipped')
  } finally {
    f.close()
  }
})
