// Wei 2026-11-30: the legacy auto-swap is removed. With no l4Distribution in trading:config, a full
// book and pending buys, the intraday entry sells nothing and records each pending buy as skipped
// with reason l4_distribution_required_for_replacement.
import assert from 'node:assert/strict'
import test from 'node:test'
import fs from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { runIntradayCheck } from './paperEntryTasks'
import { replacePendingBuyState, type PendingBuy } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'

const DAY = '2026-09-14'

test('without l4Distribution a full book with pending buys is never rotated: no sell, pending buys skipped', async () => {
  const f = l4NativeFixture()
  assert.equal((f.cfg as any).l4Distribution, undefined)
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  // Risk inputs as in paperSwingNative: green market, no halt.
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, recent_accuracy_30d: .6, computed_at: '2026-09-11T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false } }))
  f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
  f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
  f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
  f.seedRiskQuality('2026-09-11')
  f.sqls.learning.exec("CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)")
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run('l3-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))
  const maxPos = f.cfg.position.maxPositions ?? 5
  const held = ['2330', '2317', '2454', '2303', '2882', '2881', '2412', '1301'].slice(0, maxPos)
  // 2330 is under water (cost 21.5, last 20), the kind of holding the removed auto-swap evaluated for replacement.
  for (const symbol of held) {
    const cost = symbol === '2330' ? 21.5 : 20
    f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,original_shares,initial_stop,trailing_stop,highest_since_entry)
      VALUES(1,?,?,1000,?,?,'2026-08-03',1000,10,10,?)`).run(symbol, symbol, cost, cost, cost)
  }
  const symbols = [...held, '1101']
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const book = (symbol: string) => ({ symbol, status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 20, price: 20, open: 20, high: 20.5, low: 19.5, reference_price: 20, total_volume: 100000,
      bid: 20, ask: 20.05, bid_prices: [20, 19.95, 19.9, 19.85, 19.8], ask_prices: [20.05, 20.1, 20.15, 20.2, 20.25],
      bid_volume: 100, ask_volume: 100, bid_volumes: [100, 100, 100, 100, 100], ask_volumes: [100, 100, 100, 100, 100] })
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes'))
      return Response.json({ data: Object.fromEntries(symbols.map((symbol) => [symbol, book(symbol)])) })
    const one = /\/(?:orderbook|snapshot)\/([0-9A-Z]+)/.exec(url)?.[1]
    if (one) return Response.json({ data: book(one) })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
    if ((url.includes('tpex.org.tw') || url.includes('/tpex/openapi/'))) return Response.json([])
    return new Response('fixture: no upstream', { status: 503 })
  }
  const pending: PendingBuy = { symbol: '1101', name: 'candidate', signal: 'BUY', confidence: .9, ml_entry_price: 20.1,
    ml_stop_loss: 18, ml_target1: 23, ml_target2: 25, reason: 'fixture', watch_points: [], debate_verdict: 'approve',
    // risk_pct .2 ranks the candidate (0.9*20 + 0.2*500 = 118) far above 2330's weakness (61 x 1.15),
    // so the removed auto-swap sold a holding for it (on 648cdcaa it sold 2303).
    risk_pct: .2, kelly_pct: null }
  f.ports.nowMs = Date.parse(DAY + 'T10:00:00+08:00')
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: DAY, sourceRecoDate: '2026-09-11', status: 'ready',
    // 2317 is already held: an add is the allocator's call, not a replacement, so it gets no skip record.
    pendingBuys: [pending, { ...pending, symbol: '2317', name: '2317' }] }))
  await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
  // A second tick the same day records nothing new.
  f.ports.nowMs = Date.parse(DAY + 'T10:01:00+08:00')
  await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
  assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='sell'").get()?.n, 0)
  // Every holding is still there (the held 2317 may have been added to; nothing was sold).
  assert.deepEqual((f.sqls.paper.prepare('SELECT symbol FROM paper_positions WHERE shares>=1000 ORDER BY symbol').all() as any[]).map((row) => row.symbol), [...held].sort())
  const skipped = f.sqls.paper.prepare("SELECT symbol, status, reason FROM paper_execution_events WHERE reason='l4_distribution_required_for_replacement'").all() as any[]
  assert.deepEqual(skipped.map((row) => [row.symbol, row.status]), [['1101', 'skipped']])
  assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy' AND symbol='1101'").get()?.n, 0)
  f.close()
})

test('the auto-swap writer and its sell helpers are gone from the entry owner', () => {
  const entry = fs.readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
  for (const gone of ['autoSwapPlan', "'auto_swap'", 'resolveMarketSellFill', 'recordSellSettlement', 'buildSellOrderNote',
    'buildStockVisionSellOrderIntent', 'fiveSlotHoldingWeaknessScore', 'maxDailySwaps', 'swapMinHoldDays', 'soldSwapSymbols']) {
    assert.ok(!entry.includes(gone), gone)
  }
  // No worker source writes an auto_swap order or event any more.
  const writers = fs.readdirSync('src/lib').filter((file) => file.endsWith('.ts') && !file.endsWith('.test.ts'))
    .filter((file) => /source: 'auto_swap'|'auto_swap', \?/.test(fs.readFileSync('src/lib/' + file, 'utf8')))
  assert.deepEqual(writers, [])
})
