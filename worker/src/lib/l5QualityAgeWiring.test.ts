// #744: L5 quality-gate age-threshold wiring tests (xJ/xK) + tradingConfig validator cross-field checks (book <= l5Board && book <= l5OddLot).
import assert from 'node:assert/strict'
import test from 'node:test'
import fs from 'node:fs'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import {
  DEFAULT_TRADING_CONFIG,
  executionQuoteMaxAgeMs,
  validateTradingConfig,
  type ExecutionQuoteMaxAgeMs,
  type TradingConfig,
} from './tradingConfig'
import { runIntradayCheck } from './paperEntryTasks'
import { hmmLineage } from './hmmLifecycle'
import { finalizeSinglePlan } from './premarketSinglePlan'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { captureL4AccountContext } from './l4AccountContext'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { withPaperExecutionScope } from './paperExecutionScope'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { loadPendingBuySnapshot } from './pendingBuyStore'

const skip = process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs an interpreter with ml-controller deps'
const V1_SOURCE_CONSTRAINTS = { exposure_cap: 0.8, name_cap: 0.08, min_weight: 0.03, max_positions: 5 }

function cfgWithAge(executionQuoteMaxAgeMs?: ExecutionQuoteMaxAgeMs): TradingConfig {
  return {
    ...DEFAULT_TRADING_CONFIG,
    position: {
      ...DEFAULT_TRADING_CONFIG.position,
      ...(executionQuoteMaxAgeMs !== undefined ? { executionQuoteMaxAgeMs } : {}),
    },
  }
}

test('#744 validator: rejects book > l5Board and book > l5OddLot with single exact cross-field error; accepts equal and ordered bounds', () => {
  // Rejects book > l5Board (exact CR S5 counterexample: book=5000, l5Board=2000) with ONLY the cross-field error
  const bookGtBoard: ExecutionQuoteMaxAgeMs = { book: 5000, l5Board: 2000, l5OddLot: 10_000, signal: 90_000 }
  const errsBoard = validateTradingConfig(cfgWithAge(bookGtBoard)).filter(e => e.includes('executionQuoteMaxAgeMs'))
  assert.deepEqual(errsBoard, ['position.executionQuoteMaxAgeMs requires book (5000) <= l5Board (2000)'])
  assert.throws(() => executionQuoteMaxAgeMs(cfgWithAge(bookGtBoard)), /execution_quote_max_age_invalid/)

  // Rejects book > l5OddLot (book=5000, l5Board=5000, l5OddLot=3000) with ONLY the cross-field error
  const bookGtOdd: ExecutionQuoteMaxAgeMs = { book: 5000, l5Board: 5000, l5OddLot: 3000, signal: 90_000 }
  const errsOdd = validateTradingConfig(cfgWithAge(bookGtOdd)).filter(e => e.includes('executionQuoteMaxAgeMs'))
  assert.deepEqual(errsOdd, ['position.executionQuoteMaxAgeMs requires book (5000) <= l5OddLot (3000)'])
  assert.throws(() => executionQuoteMaxAgeMs(cfgWithAge(bookGtOdd)), /execution_quote_max_age_invalid/)

  // Rejects both violations together with ONLY one exact cross-field error
  const bookGtBoth: ExecutionQuoteMaxAgeMs = { book: 5000, l5Board: 2000, l5OddLot: 3000, signal: 90_000 }
  const errsBoth = validateTradingConfig(cfgWithAge(bookGtBoth)).filter(e => e.includes('executionQuoteMaxAgeMs'))
  assert.deepEqual(errsBoth, ['position.executionQuoteMaxAgeMs requires book (5000) <= l5Board (2000) and book (5000) <= l5OddLot (3000)'])
  assert.throws(() => executionQuoteMaxAgeMs(cfgWithAge(bookGtBoth)), /execution_quote_max_age_invalid/)

  // Out-of-bounds value reports ONLY the bounds error (no misleading cross-field error)
  const outOfBounds: ExecutionQuoteMaxAgeMs = { book: 20_000, l5Board: 2000, l5OddLot: 10_000, signal: 90_000 }
  const errsBounds = validateTradingConfig(cfgWithAge(outOfBounds)).filter(e => e.includes('executionQuoteMaxAgeMs'))
  assert.equal(errsBounds.length, 1, JSON.stringify(errsBounds))
  assert.match(errsBounds[0], /EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS/)

  // Accepts boundary equality (book === l5Board === l5OddLot) and strictly ordered valid values
  const equalBounds: ExecutionQuoteMaxAgeMs = { book: 3000, l5Board: 3000, l5OddLot: 3000, signal: 90_000 }
  assert.deepEqual(validateTradingConfig(cfgWithAge(equalBounds)).filter(e => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWithAge(equalBounds)), { ...equalBounds, oddLotConnectionAlive: 60_000, oddLotStaleBoardPriceMaxTicks: 5 })

  const ordered: ExecutionQuoteMaxAgeMs = { book: 1000, l5Board: 1500, l5OddLot: 4000, signal: 90_000 }
  assert.deepEqual(validateTradingConfig(cfgWithAge(ordered)).filter(e => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWithAge(ordered)), { ...ordered, oddLotConnectionAlive: 60_000, oddLotStaleBoardPriceMaxTicks: 5 })
})

// Drive the real non-swing (or15_vwap_v1) entry path where fetchFinLabL5MarketDataSnapshot supplies
// finLabL5Quote directly to quoteQualityFromL5(finLabL5Quote, l5Thresholds) at paperEntryTasks.ts:1276-1290.
async function runNonSwingL5AgeEntry(opts: {
  l5LotType: 'board_lot' | 'odd_lot'
  l5AgeMs: number
  executionQuoteMaxAgeMs?: ExecutionQuoteMaxAgeMs
}) {
  const S = '2026-10-16', T = '2026-10-19'
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = Date.parse(T + 'T00:00:00Z')
    f.sqls.ops.prepare("INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')")
      .run(S, 'fixture-' + S, T, 'fixture-' + T)
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = 'or15_vwap_v1'
    f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
    f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'

    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const nowIso = new Date(f.ports.nowMs).toISOString()
      const l5SourceIso = new Date(f.ports.nowMs - opts.l5AgeMs).toISOString()
      if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['2330'], lot_type: 'odd_lot' })
      const baseQuote: any = {
        symbol: '2330', status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
        quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
        last: 20.1, price: 20.1, open: 20, high: 20.5, low: 19.5, reference_price: 20, total_volume: 100000,
        bid: 20.05, ask: 20.1,
        bid_prices: [20.05, 20.0, 19.95, 19.9, 19.85],
        ask_prices: [20.1, 20.15, 20.2, 20.25, 20.3],
        bid_volume: 10, ask_volume: 10,
        bid_volumes: [10, 10, 10, 10, 10],
        ask_volumes: [10, 10, 10, 10, 10],
      }
      const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
      const quote = odd
        ? { ...baseQuote, lot_type: 'odd_lot', volume_unit: 'shares', bid_volume: 10000, ask_volume: 10000,
            bid_volumes: [10000, 10000, 10000, 10000, 10000], ask_volumes: [10000, 10000, 10000, 10000, 10000] }
        : baseQuote
      if (url.includes('/l5-market-data')) {
        const l5Quote = {
          ...baseQuote,
          provider: 'shioaji_proxy_orderbook',
          source_time: l5SourceIso,
          received_at: nowIso,
          lot_type: opts.l5LotType,
          volume_unit: opts.l5LotType === 'odd_lot' ? 'shares' : 'lots',
          bid_volumes: opts.l5LotType === 'odd_lot' ? [10000, 10000, 10000, 10000, 10000] : [10, 10, 10, 10, 10],
          ask_volumes: opts.l5LotType === 'odd_lot' ? [10000, 10000, 10000, 10000, 10000] : [10, 10, 10, 10, 10],
        }
        return Response.json({ status: 'ok', quotes: { '2330': l5Quote } })
      }
      if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
        return Response.json({ data: { '2330': quote } })
      }
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
      if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
      if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
      if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
      if (url.includes('/kbars/')) {
        const px = url.includes('/0050') ? 100 : 20
        const open = Date.parse(T + 'T09:00:00+08:00')
        const recross = 20 // 09:20
        const close = (i: number) => px + (px === 20 ? (i === recross - 1 ? -0.01 : i >= 20 ? 0.1 : i >= 15 ? -0.01 : 0) : 0)
        return Response.json({
          status: 'ok', source: 'streaming_tick_accumulator', completed_only: true,
          subscribed_at: `${T}T08:55:00.000+08:00`,
          data: Array.from({ length: recross + 1 }, (_, i) => ({
            ts: new Date(open + i * 60000).toISOString(),
            open: close(i), high: close(i), low: px === 20 && i < 15 ? 19 : close(i), close: close(i), volume: 100,
          })),
        })
      }
      if (url.includes('taifex')) return new Response('', { status: 503 })
      throw new Error('unseeded_native_source:' + url)
    }

    if (opts.executionQuoteMaxAgeMs) {
      assert.equal(validateTradingConfig(cfgWithAge(opts.executionQuoteMaxAgeMs)).some(e => e.includes('executionQuoteMaxAgeMs')), false)
      f.cfg.position.executionQuoteMaxAgeMs = opts.executionQuoteMaxAgeMs
    }
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS, recent_accuracy_30d: 0.6,
      computed_at: S + 'T14:40:00+08:00',
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    const dates: string[] = []
    for (let ms = Date.parse(S + 'T00:00:00Z'); dates.length < 60; ms -= 86400000)
      if (![0, 6].includes(new Date(ms).getUTCDay())) dates.unshift(new Date(ms).toISOString().slice(0, 10))
    f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),(?,30000,10,'green')").run(S, dates.at(-2)!)
    f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(S)
    f.sqls.market.prepare("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)")
      .run(S, S + 'T14:00:00Z')
    f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: S, computedAt: S + 'T14:00:00Z' })))
    f.seedRiskQuality(S)
    f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
    useV2PrivatePolicy(f.cfg, { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 })
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE'),(2,'0050','benchmark','TWSE')")
    for (const d of dates) f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(2,?,?)').run(d, d === dates.at(-1) ? 100 : 98)
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,?,20,20.5,19.5,20,20,1000000)').run(S)

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, S))).result
    f.sqls.core.prepare(`INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(1,'2330','fixture',?,1,50,'synthetic fixture','HOLD',.5,0,1,1,?)`)
      .run(S, JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: false, hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)) }))
    const script = fileURLToPath(new URL('../../../ml-controller/tests/l4_native_chain_allocator.py', import.meta.url))
    const allocated = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', script], {
      input: JSON.stringify({
        account, identity: l3,
        hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)), reward_ledger: [],
        constraints: { ...V1_SOURCE_CONSTRAINTS, buy_cost: 0.001425, sell_cost: 0.004425, name_cap: 0.08 },
      }),
      encoding: 'utf8',
    })
    assert.equal(allocated.status, 0, allocated.stderr)
    const parsed = JSON.parse(allocated.stdout.split('\n').find(line => line.startsWith('{"policy"'))!)
    f.cfg.l4Distribution = parsed.policy
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    const plan = parsed.envelope.plan
    await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, parsed.envelope))
    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    const pending = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, T, { allowFallbackRecent: false }))).result.pendingBuys
    assert.deepEqual(pending.map(p => p.symbol), ['2330'])
    await withPaperExecutionScope(f.ports, async () => {
      assert.equal((await finalizeSinglePlan(f.env, T, { plan_id: plan.plan_id, signal_date: S, context_hash: 'f'.repeat(64) })).ready, true)
    })

    f.ports.nowMs = Date.parse(`${T}T09:22:00+08:00`)
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const buys = f.sqls.paper.prepare("SELECT symbol,shares,price,note FROM paper_orders WHERE side='buy' ORDER BY id").all() as any[]
    const events = f.sqls.paper.prepare('SELECT event_type,status,reason,detail_json,source FROM paper_execution_events WHERE symbol=? ORDER BY id').all('2330') as any[]
    return { buys, events }
  } finally {
    f.close()
  }
}

test('#744 L5 quality-gate board age wiring (xJ): KV l5Board controls stale_l5_quote on non-swing board-lot L5 snapshot', { skip }, async () => {
  // Default l5Board=3000 accepts 2000ms quote and buys; tight valid KV l5Board=1500 (book=1000<=1500) blocks as stale_l5_quote.
  const defPass = await runNonSwingL5AgeEntry({ l5LotType: 'board_lot', l5AgeMs: 2_000 })
  assert.equal(defPass.buys.length, 1, JSON.stringify(defPass.events.map(e => [e.status, e.reason])))

  const tightBlock = await runNonSwingL5AgeEntry({
    l5LotType: 'board_lot', l5AgeMs: 2_000,
    executionQuoteMaxAgeMs: { book: 1000, l5Board: 1500, l5OddLot: 10_000, signal: 90_000 },
  })
  assert.equal(tightBlock.buys.length, 0, JSON.stringify(tightBlock.events.map(e => [e.status, e.reason])))
  assert.ok(
    tightBlock.events.some(e => e.reason === 'stale_l5_quote' || String(e.detail_json ?? '').includes('stale_l5_quote')),
    JSON.stringify(tightBlock.events),
  )

  // Default l5Board=3000 rejects 4000ms quote; relaxed valid KV l5Board=5000 (book=1500<=5000) accepts and buys.
  const defBlock = await runNonSwingL5AgeEntry({ l5LotType: 'board_lot', l5AgeMs: 4_000 })
  assert.equal(defBlock.buys.length, 0, JSON.stringify(defBlock.events.map(e => [e.status, e.reason])))
  assert.ok(
    defBlock.events.some(e => e.reason === 'stale_l5_quote' || String(e.detail_json ?? '').includes('stale_l5_quote')),
    JSON.stringify(defBlock.events),
  )

  const loosePass = await runNonSwingL5AgeEntry({
    l5LotType: 'board_lot', l5AgeMs: 4_000,
    executionQuoteMaxAgeMs: { book: 1500, l5Board: 5000, l5OddLot: 10_000, signal: 90_000 },
  })
  assert.equal(loosePass.buys.length, 1, JSON.stringify(loosePass.events.map(e => [e.status, e.reason])))
})

test('#744 L5 quality-gate odd-lot age wiring (xK): KV l5OddLot controls stale_l5_quote on non-swing odd-lot L5 snapshot', { skip }, async () => {
  // Default l5OddLot=10000 accepts 6000ms odd-lot quote and buys; tight valid KV l5OddLot=4000 (book=1500<=4000) blocks as stale_l5_quote.
  const defPass = await runNonSwingL5AgeEntry({ l5LotType: 'odd_lot', l5AgeMs: 6_000 })
  assert.equal(defPass.buys.length, 1, JSON.stringify(defPass.events.map(e => [e.status, e.reason])))

  const tightBlock = await runNonSwingL5AgeEntry({
    l5LotType: 'odd_lot', l5AgeMs: 6_000,
    executionQuoteMaxAgeMs: { book: 1500, l5Board: 3000, l5OddLot: 4000, signal: 90_000 },
  })
  assert.equal(tightBlock.buys.length, 0, JSON.stringify(tightBlock.events.map(e => [e.status, e.reason])))
  assert.ok(
    tightBlock.events.some(e => e.reason === 'stale_l5_quote' || String(e.detail_json ?? '').includes('stale_l5_quote')),
    JSON.stringify(tightBlock.events),
  )

  // Default l5OddLot=600000 rejects 605000ms odd-lot quote; relaxed valid KV l5OddLot=700000 accepts and buys.
  const defBlock = await runNonSwingL5AgeEntry({ l5LotType: 'odd_lot', l5AgeMs: 605_000 })
  assert.equal(defBlock.buys.length, 0, JSON.stringify(defBlock.events.map(e => [e.status, e.reason])))
  assert.ok(
    defBlock.events.some(e => e.reason === 'stale_l5_quote' || String(e.detail_json ?? '').includes('stale_l5_quote')),
    JSON.stringify(defBlock.events),
  )

  const loosePass = await runNonSwingL5AgeEntry({
    l5LotType: 'odd_lot', l5AgeMs: 605_000,
    executionQuoteMaxAgeMs: { book: 1500, l5Board: 3000, l5OddLot: 700_000, signal: 90_000 },
  })
  assert.equal(loosePass.buys.length, 1, JSON.stringify(loosePass.events.map(e => [e.status, e.reason])))
})
