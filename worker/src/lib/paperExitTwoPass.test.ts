/**
 * PR #983 r2 review: the PRODUCTION two-pass loops (13:24 force close, EOD exit) and the sell-retry quote refresh.
 * A pg_55P03 is injected on one symbol's batch; every other statement runs on the native sqlite fixture.
 */
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  completeExitRefillOrNull,
  forceDayTradeClose,
  isConfirmedLimitDownNoBid,
  isLimitDownNoDepth,
  pollIntradayStopLoss,
  resolvePositionExitSellFill,
  runEODExit,
  sendSellFailureDiscordAlertOnce,
  SELL_FAILURE_ALERT_DEDUP_PREFIX,
} from './paperExitTasks'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'
import {
  executePaperSellBatch,
  PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR,
  PaperSellAbortError,
  type PaperSellQuoteRefreshEvent,
} from './paperSellTransaction'
import { advancePaperExecutionClock, withPaperExecutionScope } from './paperExecutionScope'
import { createStaticPgSqlRegistry, PgD1AdapterError, registerPgSqlRegistry, runWithDbRouting } from './pgD1Adapter'
import { PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL } from './pgDomainTransaction'
import type { IntradayOHLC } from './paperIntradayData'
import { createMemoryKV } from './sqliteTestHarness.testSupport'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { fixtureStoredRiskV2 } from './riskProtocol.testSupport'
import { canonicalRiskJson } from './riskPacketCodec'
import { getTradingConfig } from './tradingConfig'

const DAY = '2026-09-14'
const at = (hms: string) => Date.parse(`${DAY}T${hms}+08:00`)

interface Scenario {
  start: string
  entryDate: string
  /** Called before each symbol's sell batch; `n` counts that symbol's batches from 1. */
  onSell?: (symbol: string, n: number) => void | Promise<void>
  /** Changes a symbol's quote per fetch; `n` counts order-book fetches from 1. */
  quote?: (symbol: string, n: number) => Record<string, unknown>
  /** Optional raw response override for broker quote requests after initial fetch (e.g. HTTP 503 on refresh). */
  onRefreshFetch?: (url: string) => Response | undefined
}

function buildFixture(entryDate: string) {
  const f = l4NativeFixture()
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
  f.sqls.learning.exec(`CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
    singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, promoted_at TEXT, updated_at TEXT)`)
  f.kvs.set('ml:adaptive_params', JSON.stringify({ version: 'test', computed_at: `${DAY}T00:00:00Z` }))
  f.kvs.set('market:daytrade_eligible', JSON.stringify(['2330', '2317']))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  for (const domain of DATA_DOMAINS) f.kvs.set(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z',
  })))
  f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE'), (2, '2317', 'HonHai', 'TWSE');
    INSERT INTO market_risk(date, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d, margin_ratio, adl_trend, bull_alignment_pct, risk_score, risk_level)
    VALUES ('2026-09-10', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green'),
           ('2026-09-11', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green')`)
  f.sqls.market.exec(`INSERT INTO market_breadth(date, advance_ratio, bull_alignment_pct) VALUES ('2026-09-11', 0.6, 60);
    INSERT INTO market_regime_factor_packets(date, schema_version, score, level, factor_json, contribution_json, source_json, freshness_json, missing_reason_json, lineage_json, generated_at)
    VALUES ('2026-09-11', 'market-regime-factor-packet-v1', 10, 'green', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-11T14:00:00Z');
    INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES
      (1, '2026-09-11', 100, 101, 99, 100, 50000000), (2, '2026-09-11', 50, 51, 49, 50, 50000000)`)
  f.sqls.paper.exec(`INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
    VALUES (1, '2026-09-11', 1000000, 150000, 1150000, 100000, 0.1)`)
  f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares) VALUES
      (1, '2330', 'TSMC', 1000, 100, 100, ?, 95, 95, 100, 2.0, 110, 120, 0, 1000),
      (1, '2317', 'HonHai', 1000, 50, 50, ?, 47, 47, 50, 2.0, 55, 60, 0, 1000)`).run(entryDate, entryDate)
  f.seedRiskQuality('2026-09-11', 10)
  const quality = f.sqls.core.prepare("SELECT checksum FROM market_risk_quality_v1 WHERE date='2026-09-11'").get() as { checksum: string }
  const stress = fixtureStoredRiskV2('2026-09-11', 10, 'green')
  const stressJson = canonicalRiskJson(stress)
  f.sqls.core.prepare(`INSERT OR REPLACE INTO market_risk_stress_v2(date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at)
    VALUES ('2026-09-11', 'market-risk-stress-v2', 'complete', ?, ?, ?, ?, ?, ?, '2026-09-11T14:00:00Z')`)
    .run(stress.score, stress.calibrated_score, stress.level, quality.checksum, stressJson, createHash('sha256').update(stressJson).digest('hex'))
  ;(f.env as any).SHIOAJI_PROXY_URL = 'https://proxy.test'
  ;(f.env as any).PROXY_SERVICE_TOKEN = 'tok'
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/webhook'
  return f
}

async function runScenario(s: Scenario, run: (env: Bindings) => Promise<unknown>) {
  const f = buildFixture(s.entryDate)
  const attempts: string[] = []
  const sources: string[] = []
  const inner = f.ports.databases.paper
  const paper = {
    prepare(sql: string) {
      const stmt = inner.prepare(sql)
      return {
        bind: (...args: unknown[]) => Object.assign(stmt.bind(...args), { __sql: sql, __args: args }),
        first: (...a: any[]) => (stmt.first as any)(...a),
        all: () => stmt.all(),
        run: () => stmt.run(),
        raw: (o?: any) => stmt.raw(o),
      }
    },
    async batch(stmts: any[]) {
      const order = stmts.find((x) => /INSERT INTO paper_orders/.test(String(x?.__sql)))
      if (order) {
        const symbol = String(order.__args[1])
        attempts.push(symbol)
        if (symbol === '2317' && /'eod_tp1'/.test(String(order.__sql))) sources.push('eod_tp1')
        await s.onSell?.(symbol, attempts.filter((x) => x === symbol).length)
      }
      return inner.batch(stmts)
    },
    exec: (q: string) => inner.exec(q),
  } as unknown as D1Database
  f.env.PAPER_DB = paper
  let fetches = 0
  const iso = new Date(at(s.start)).toISOString()
  const baseQuote = (symbol: string, px: number, ref: number) => ({
    symbol, status: 'ok', source: 'shioaji', source_time: iso, received_at: iso, confirmed_at: iso, quote_time: iso,
    quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
    last: px, price: px, open: ref, high: ref, low: 1, reference_price: ref, total_volume: 50000,
    bid: px, ask: px + 0.1, bid_volume: 100, ask_volume: 100,
    bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4], ask_prices: [px + 0.1, px + 0.2, px + 0.3, px + 0.4, px + 0.5],
    bid_volumes: [100, 100, 100, 100, 100], ask_volumes: [100, 100, 100, 100, 100],
  })
  const fetchFrozen = async (input: RequestInfo | URL): Promise<Response> => {
    if (String(input).endsWith('/orderbooks')) fetches += 1
    if (fetches > 1) {
      const custom = s.onRefreshFetch?.(String(input))
      if (custom) return custom
    }
    const data = Object.fromEntries([baseQuote('2330', 92, 100), baseQuote('2317', 46, 50)]
      .map((q) => [q.symbol, { ...q, ...(s.quote?.(q.symbol, fetches) ?? {}) }]))
    return Response.json({ status: 'ok', quotes: data, orderbooks: data, data })
  }
  let error = ''
  const scoped = await withPaperExecutionScope(
    { ...f.ports, nowMs: at(s.start), databases: { ...f.ports.databases, paper }, fetchFrozen },
    () => run(f.env).then(() => undefined, (e) => { error = String(e?.message ?? e) }),
  )
  const all = (sql: string) => f.sqls.paper.prepare(sql).all() as any[]
  return {
    f, attempts, sources, error, fetches,
    alerts: scoped.notifications.filter((n) => /sell failed for/.test(n.message)).map((n) => n.message),
    orders: all('SELECT symbol, shares, price, total_cost FROM paper_orders ORDER BY id'),
    settlements: all('SELECT symbol, amount FROM paper_settlements ORDER BY id'),
    filled: all("SELECT symbol, detail_json FROM paper_execution_events WHERE status='filled' ORDER BY id"),
    left: all('SELECT symbol FROM paper_positions WHERE shares>0').map((r) => r.symbol),
  }
}
const lockTimeout = () => new PgD1AdapterError('pg_55P03', 'paper', 'deadbeef', '55P03')
const loops = {
  daytrade: { start: '13:24:05', entryDate: DAY, run: async (env: Bindings) => forceDayTradeClose(env, await getTradingConfig(env.KV), DAY) },
  eod: { start: '13:20:05', entryDate: '2026-09-10', run: (env: Bindings) => runEODExit(env) },
} as const

// Holdings are read in symbol order, so 2317 is always the first one tried.
for (const [name, loop] of Object.entries(loops)) {
  test(`${name}: production loop defers only the locked symbol, sells it once in pass 2 at the refreshed price`, async () => {
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol !== '2317' || n !== 1) return
        advancePaperExecutionClock(at(loop.start) + 6_000)
        throw lockTimeout()
      },
      quote: (symbol, n) => symbol === '2317' && n > 1 ? { last: 45, price: 45, bid: 45, bid_prices: [45, 44.9, 44.8, 44.7, 44.6] } : {},
    }, loop.run)
    assert.equal(r.error, '')
    assert.deepEqual(r.attempts, ['2317', '2330', '2317'], 'the other holding sells before the retry')
    assert.deepEqual(r.orders.map((o) => o.symbol), ['2330', '2317'])
    assert.deepEqual(r.settlements.map((o) => o.symbol), ['2330', '2317'])
    assert.equal(r.orders[1].price, 44.95, 'the retry uses the quote fetched after the lock wait')
    assert.equal(r.settlements[1].amount, r.orders[1].total_cost)
    assert.deepEqual(r.left, [])
    assert.deepEqual(r.alerts, [], 'a symbol that sold in pass 2 is not a failure')
  })

  test(`${name}: an unusable refreshed quote falls back to the original price and still sells`, async () => {
    for (const bad of [{ last: 0, price: 0 }, { last: Number.NaN, price: 'x' }, { bid: null, bid_prices: [], bid_volume: 0, bid_volumes: [] }]) {
      const r = await runScenario({
        ...loop,
        onSell: (symbol, n) => {
          if (symbol !== '2317' || n !== 1) return
          advancePaperExecutionClock(at(loop.start) + 6_000)
          throw lockTimeout()
        },
        quote: (symbol, n) => symbol === '2317' && n > 1 ? bad : {},
      }, loop.run)
      assert.equal(r.error, '')
      assert.equal(r.orders.find((o) => o.symbol === '2317')?.price, 45.95)
      assert.equal(r.filled.length, 2)
    }
  })

  test(`${name}: confirmed limit-down with no bid on refresh aborts sell, keeps position, fails task and alerts (SA §6)`, async () => {
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol !== '2317' || n !== 1) return
        advancePaperExecutionClock(at(loop.start) + 6_000)
        throw lockTimeout()
      },
      quote: (symbol, n) => symbol === '2317' && n > 1
        ? { last: 45, price: 45, bid: null, ask: 45, bid_prices: [], bid_volume: 0, bid_volumes: [], ask_prices: [45], ask_volumes: [500] }
        : {},
    }, loop.run)
    assert.deepEqual(r.left, ['2317'], 'confirmed limit-down no-bid holding must stay in paper_positions')
    assert.deepEqual(r.orders.map((o) => o.symbol), ['2330'], 'no order for limit-down symbol; other holdings still sell')
    assert.deepEqual(r.settlements.map((o) => o.symbol), ['2330'])
    assert.match(r.error, /_incomplete:2317/)
    assert.equal(r.alerts.length, 1)
    assert.match(r.alerts[0], /tw_equity_limit_down_unfilled/)
  })

  test(`${name}: limit-down lock is confirmed from the previous close when the broker quote has no reference price`, async () => {
    // shioaji-proxy /orderbooks, /snapshots and /quotes never send reference_price; the band must come from the last close.
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol !== '2317' || n !== 1) return
        advancePaperExecutionClock(at(loop.start) + 6_000)
        throw lockTimeout()
      },
      quote: (symbol, n) => ({
        reference_price: undefined,
        ...(symbol === '2317' && n > 1
          ? { last: 45, price: 45, bid: null, ask: 45, bid_prices: [0, 0, 0, 0, 0], bid_volume: 0, bid_volumes: [0, 0, 0, 0, 0], ask_prices: [45], ask_volumes: [500] }
          : {}),
      }),
    }, loop.run)
    assert.deepEqual(r.left, ['2317'], 'a locked holding must not be booked as sold at the old price')
    assert.deepEqual(r.orders.map((o) => o.symbol), ['2330'])
    assert.match(r.error, /_incomplete:2317/)
    assert.equal(r.alerts.length, 1)
  })

  test(`${name}: missing/failed quote refresh falls back to original price and still sells (SA §6)`, async () => {
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol !== '2317' || n !== 1) return
        advancePaperExecutionClock(at(loop.start) + 6_000)
        throw lockTimeout()
      },
      onRefreshFetch: () => new Response('upstream_unavailable', { status: 503 }),
    }, loop.run)
    assert.equal(r.error, '')
    assert.deepEqual(r.left, [])
    assert.equal(r.orders.find((o) => o.symbol === '2317')?.price, 45.95)
    assert.deepEqual(r.alerts, [])
  })

  test(`${name}: proxy 503 no_depth on refresh at limit-down (from previous close) aborts sell, keeps position and alerts (SA r3 §6)`, async () => {
    const noDepth503 = () => Response.json(
      { detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '2317': { symbol: '2317', status: 'no_depth', lot_type: 'board_lot' } } } },
      { status: 503 },
    )
    // EOD can already be at limit-down in pass 1 (with no monitoring quote on pass 2);
    // both EOD and 13:24 daytrade can start above limit-down in pass 1 and hit limit-down + no_depth on retry.
    const variants = name === 'eod'
      ? [{ pass1Px: 45, monitoringPx: null }, { pass1Px: 46, monitoringPx: 45 }]
      : [{ pass1Px: 46, monitoringPx: 45 }]
    for (const v of variants) {
      const r = await runScenario({
        ...loop,
        onSell: (symbol, n) => {
          if (symbol !== '2317' || n !== 1) return
          advancePaperExecutionClock(at(loop.start) + 6_000)
          throw lockTimeout()
        },
        quote: (symbol) => ({
          reference_price: undefined,
          ...(symbol === '2317'
            ? { last: v.pass1Px, price: v.pass1Px, bid: v.pass1Px, ask: v.pass1Px + 0.05, bid_prices: [v.pass1Px], bid_volumes: [100], ask_prices: [v.pass1Px + 0.05], ask_volumes: [100] }
            : {}),
        }),
        onRefreshFetch: (url) => {
          if (url.includes('/orderbook')) return noDepth503()
          return v.monitoringPx != null
            ? Response.json({ status: 'ok', data: { '2317': { symbol: '2317', last: v.monitoringPx, price: v.monitoringPx } } })
            : new Response('unavailable', { status: 503 })
        },
      }, loop.run)
      assert.deepEqual(r.left, ['2317'], `variant=${JSON.stringify(v)}: locked holding must stay in paper_positions`)
      assert.deepEqual(r.orders.map((o) => o.symbol), ['2330'], `variant=${JSON.stringify(v)}: other holdings still sell`)
      assert.deepEqual(r.settlements.map((o) => o.symbol), ['2330'])
      assert.match(r.error, /_incomplete:2317/)
      assert.equal(r.alerts.length, 1)
      assert.match(r.alerts[0], /tw_equity_limit_down_unfilled/)
    }
  })

  test(`${name}: proxy 503 no_depth on refresh when NOT at limit-down falls back to original price and still sells (SA r3 §6)`, async () => {
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol !== '2317' || n !== 1) return
        advancePaperExecutionClock(at(loop.start) + 6_000)
        throw lockTimeout()
      },
      quote: () => ({ reference_price: undefined }),
      onRefreshFetch: (url) => url.includes('/orderbook')
        ? Response.json(
          { detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '2317': { symbol: '2317', status: 'no_depth', lot_type: 'board_lot' } } } },
          { status: 503 },
        )
        : new Response('unavailable', { status: 503 }),
    }, loop.run)
    assert.equal(r.error, '')
    assert.deepEqual(r.left, [])
    assert.equal(r.orders.find((o) => o.symbol === '2317')?.price, 45.95)
    assert.deepEqual(r.alerts, [])
  })

  test(`${name}: other 5xx (stale_depth) at limit-down still falls back to original price and sells (SA r3 §6)`, async () => {
    const pass1Px = name === 'eod' ? 45 : 46
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol !== '2317' || n !== 1) return
        advancePaperExecutionClock(at(loop.start) + 6_000)
        throw lockTimeout()
      },
      quote: (symbol) => ({
        reference_price: undefined,
        ...(symbol === '2317'
          ? { last: pass1Px, price: pass1Px, bid: pass1Px, ask: pass1Px + 0.05, bid_prices: [pass1Px], bid_volumes: [100], ask_prices: [pass1Px + 0.05], ask_volumes: [100] }
          : {}),
      }),
      onRefreshFetch: (url) => url.includes('/orderbook')
        ? Response.json(
          { detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '2317': { symbol: '2317', status: 'stale_depth', lot_type: 'board_lot' } } } },
          { status: 503 },
        )
        : Response.json({ status: 'ok', data: { '2317': { symbol: '2317', last: 45, price: 45 } } }),
    }, loop.run)
    assert.equal(r.error, '')
    assert.deepEqual(r.left, [])
    assert.equal(r.orders.find((o) => o.symbol === '2317')?.price, Number((pass1Px - 0.05).toFixed(2)))
    assert.deepEqual(r.alerts, [])
  })

  test(`${name}: a symbol still deferred when the session closes is a failed sell, never a silent success`, async () => {
    const r = await runScenario({
      ...loop,
      onSell: (symbol, n) => {
        if (symbol === '2330') advancePaperExecutionClock(at('13:25:01'))
        if (symbol === '2317' && n === 1) throw lockTimeout()
      },
    }, loop.run)
    assert.deepEqual(r.left, ['2317'])
    assert.match(r.error, /_incomplete:2317/)
    assert.equal(r.alerts.length, 1)
  })

  test(`${name}: a lock timeout after the sell has committed never re-enters pass 2`, async () => {
    const r = await runScenario({
      ...loop,
      onSell: () => {},
    }, async (env) => {
      const paper = (env as any).PAPER_DB
      const prepare = paper.prepare.bind(paper)
      let thrown = false
      paper.prepare = (sql: string) => {
        if (!thrown && /INSERT INTO paper_execution_events/.test(sql) && r0.sold()) { thrown = true; throw lockTimeout() }
        return prepare(sql)
      }
      const batch = paper.batch.bind(paper)
      let sold = false
      const r0 = { sold: () => sold }
      paper.batch = async (stmts: any[]) => { const res = await batch(stmts); sold = true; return res }
      return loop.run(env)
    })
    assert.deepEqual(r.attempts, ['2317', '2330'], 'no second sell attempt for a committed sell')
    assert.deepEqual(r.orders.map((o) => o.symbol), ['2317', '2330'])
    assert.match(r.error, /_incomplete:2317/, 'the lost audit event still fails the task')
    assert.doesNotMatch(r.alerts[0] ?? '', /paper_position_changed|deferr/)
  })
}

test('a failed Discord delivery does not use up the once-a-day sell alert; KV errors still alert', async () => {
  const kv = createMemoryKV()
  const sent: string[] = []
  let status = 500
  const originalFetch = globalThis.fetch
  globalThis.fetch = (async (_url: any, init: any) => { sent.push(String(init?.body)); return new Response(null, { status }) }) as typeof fetch
  try {
    const env = { KV: kv, DISCORD_WEBHOOK_URL: 'https://discord.test/webhook' } as unknown as Bindings
    assert.equal(await sendSellFailureDiscordAlertOnce(env, DAY, '2317', 'm1'), false)
    assert.equal(await kv.get(`${SELL_FAILURE_ALERT_DEDUP_PREFIX}1:${DAY}:2317`), null)
    status = 204
    assert.equal(await sendSellFailureDiscordAlertOnce(env, DAY, '2317', 'm2'), true)
    assert.equal(await sendSellFailureDiscordAlertOnce(env, DAY, '2317', 'm3'), false)
    assert.equal(sent.length, 2)
    const brokenKv = { get() { throw new Error('kv_down') }, put() { throw new Error('kv_down') } } as unknown as KVNamespace
    assert.equal(await sendSellFailureDiscordAlertOnce({ ...env, KV: brokenKv } as Bindings, DAY, '2330', 'm4'), true)
    assert.equal(sent.length, 3)
  } finally {
    globalThis.fetch = originalFetch
  }
})

for (const [name, loop] of Object.entries(loops)) test(`${name}: a slow Discord never delays the next holding, and the task still ends only after the alert`, async () => {
  const order: string[] = []
  const kvGate = { release: () => {} }
  const r = await runScenario({
    ...loop,
    onSell: (symbol) => {
      order.push(symbol)
      if (symbol === '2330') kvGate.release()
      if (symbol === '2317') throw new Error('d1_boom')
    },
  }, async (env) => {
    const get = env.KV.get.bind(env.KV) as any
    const blocked = new Promise<void>((resolve) => { kvGate.release = resolve })
    ;(env.KV as any).get = async (key: string, ...rest: unknown[]) => {
      if (String(key).startsWith(SELL_FAILURE_ALERT_DEDUP_PREFIX)) {
        await Promise.race([blocked, new Promise((_, reject) => setTimeout(() => reject(new Error('alert blocked the sells')), 1_500))])
        await new Promise((resolve) => setTimeout(resolve, 50))
        order.push('alert')
        return null
      }
      return get(key, ...rest)
    }
    return loop.run(env)
  })
  assert.deepEqual(order, ['2317', '2330', 'alert'])
  assert.match(r.error, /_incomplete:2317/)
  assert.equal(r.alerts.length, 1, 'the task ends only after the alert was sent')
})

test('eod TP1: a limit-down lock without a broker reference price aborts the partial sell too', async () => {
  const r = await runScenario({
    ...loops.eod,
    onSell: (symbol, n) => {
      if (symbol !== '2317' || n !== 1) return
      advancePaperExecutionClock(at(loops.eod.start) + 6_000)
      throw lockTimeout()
    },
    quote: (symbol, n) => ({
      reference_price: undefined,
      ...(symbol !== '2317' ? {} : n > 1
        ? { last: 45, price: 45, bid: null, ask: 45, bid_prices: [0], bid_volume: 0, bid_volumes: [0], ask_prices: [45], ask_volumes: [500] }
        : { last: 55, price: 55, high: 55, bid: 55, ask: 55.1, bid_prices: [55], bid_volumes: [100], ask_prices: [55.1], ask_volumes: [100] }),
    }),
  }, async (env) => {
    await env.PAPER_DB!.prepare("UPDATE paper_positions SET shares=2000, original_shares=2000 WHERE symbol='2317'").run()
    return loops.eod.run(env)
  })
  assert.deepEqual(r.attempts, ['2317', '2330'], 'the retry stops before any write')
  assert.deepEqual(r.orders.map((o) => o.symbol), ['2330'])
  assert.deepEqual({ ...r.f.sqls.paper.prepare("SELECT shares, tp1_hit FROM paper_positions WHERE symbol='2317'").get() }, { shares: 2000, tp1_hit: 0 })
  assert.deepEqual(r.sources, ['eod_tp1'], 'the aborted order was the TP1 partial sell')
  assert.match(r.error, /paper_eod_exit_incomplete:2317/)
  assert.equal(r.alerts.length, 1)
})

test('eod: an unreadable previous close never blocks the retry; the holding still sells', async () => {
  let failing = false
  let failed = 0
  const r = await runScenario({
    ...loops.eod,
    onSell: (symbol, n) => {
      if (symbol === '2330') failing = true
      if (symbol !== '2317' || n !== 1) return
      advancePaperExecutionClock(at(loops.eod.start) + 6_000)
      throw lockTimeout()
    },
    quote: () => ({ reference_price: undefined }),
  }, (env) => {
    const prepare = env.MARKET_DB!.prepare.bind(env.MARKET_DB)
    env.MARKET_DB!.prepare = (sql: string) => {
      if (failing && /stock_prices/.test(sql)) { failed += 1; throw new Error('market_unreadable') }
      return prepare(sql)
    }
    return loops.eod.run(env)
  })
  assert.ok(failed > 0, 'the previous-close read was attempted and failed')
  assert.equal(r.error, '')
  assert.deepEqual(r.left, [])
})

test('every sell-retry refresh aborts on a confirmed limit-down lock or limit-down no_depth and can fall back to the previous close', () => {
  const source = fs.readFileSync(new URL('./paperExitTasks.ts', import.meta.url), 'utf8')
  const refreshes = source.split('refreshSellOnRetry: async () => {').slice(1).map((chunk) => chunk.slice(0, chunk.indexOf('statements: ')))
  assert.equal(refreshes.length, 5)
  for (const [i, body] of refreshes.entries()) {
    assert.match(body, /isConfirmedLimitDownNoBid\([\s\S]*throw new PaperSellAbortError\(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR\)/, `refresh ${i}`)
    assert.match(body, /isLimitDownNoDepth\([\s\S]*throw new PaperSellAbortError\(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR\)/, `refresh ${i}`)
    assert.match(body, /quote\.referencePrice \?\? (prevCloseRow\?\.close|pass2PrevCloses\.get|prevCloseMapSell\.get)/, `refresh ${i}`)
    if (body.includes('refreshedBooks')) assert.match(body, /NoBid\(refreshedBooks\.boardLot, fallbackRef\) \|\|\s+isConfirmedLimitDownNoBid\(refreshedBooks\.oddLot, fallbackRef\)/, `refresh ${i}`)
  }
})

test('isLimitDownNoDepth uses TW equity tick-size limit-down band and never triggers on non-no_depth, above-limit, 0, NaN or missing ref (SA r3 §6)', () => {
  const band555 = resolveTwEquityPriceBand(55.5)
  assert.ok(band555.limitDown != null)
  assert.equal(isLimitDownNoDepth(true, [{ last: 45 }], 50), true)
  assert.equal(isLimitDownNoDepth(true, [null, { last: band555.limitDown }], 55.5), true)
  assert.equal(isLimitDownNoDepth(true, [{ last: 46 }], 50), false)
  assert.equal(isLimitDownNoDepth(false, [{ last: 45 }], 50), false)
  assert.equal(isLimitDownNoDepth(true, [{ last: 0 }, { last: Number.NaN }], 50), false)
  assert.equal(isLimitDownNoDepth(true, [{ last: 45 }], undefined), false)
})

async function runIntradayRetryScenario(input: {
  initialPx2317: number
  pass1BookPx2317: number
  refreshStatus: 'no_depth' | 'stale_depth' | 'http_503'
}) {
  const f = buildFixture('2026-09-10')
  f.kvs.set('db:routing:v1:paper', JSON.stringify({ mode: 'pg_only' }))
  ;(f.env as any).HYPERDRIVE = { connectionString: 'postgres://mock.local/paper' }
  let nowMs = at('10:15:00')
  let forUpdateCalls = 0
  let retryOrderbook2317Fetches = 0
  let initialQuoteServed = false
  const alerts: string[] = []
  const realNow = Date.now
  const realFetch = globalThis.fetch
  const origConsoleError = console.error
  const makeQuote = (symbol: string, px: number) => {
    const iso = new Date(nowMs).toISOString()
    return {
      symbol, status: 'ok', source: 'shioaji', source_time: iso, received_at: iso, confirmed_at: iso, quote_time: iso,
      quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
      last: px, price: px, open: px, high: px, low: px, total_volume: 50000,
      bid: px, ask: px + 0.1, bid_volume: 100, ask_volume: 100,
      bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4], ask_prices: [px + 0.1, px + 0.2, px + 0.3, px + 0.4, px + 0.5],
      bid_volumes: [100, 100, 100, 100, 100], ask_volumes: [100, 100, 100, 100, 100],
    }
  }
  registerPgSqlRegistry({
    resolve(_domain, d1Sql, params) {
      return {
        pgSql: d1Sql,
        params,
        direction: /^\s*(SELECT|PRAGMA|WITH)\b/i.test(d1Sql) ? 'read' : 'write',
        sha8: 'mock0000',
      }
    },
  })
  Date.now = () => nowMs
  console.error = () => {}
  globalThis.fetch = (async (reqInput: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = String(reqInput)
    if (url.includes('discord.test')) {
      const body = typeof init?.body === 'string' ? init.body : ''
      if (/sell failed for|lock timeout/.test(body)) alerts.push(body)
      return new Response(null, { status: 204 })
    }
    const bodyText = typeof init?.body === 'string' ? init.body : ''
    const symbols: string[] = bodyText ? (JSON.parse(bodyText).symbols ?? []) : []
    if (url.includes('/orderbook') && symbols.includes('2317') && forUpdateCalls >= 1) {
      retryOrderbook2317Fetches += 1
      if (input.refreshStatus === 'http_503') return new Response('upstream_unavailable', { status: 503 })
      return Response.json(
        { detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '2317': { symbol: '2317', status: input.refreshStatus, lot_type: 'board_lot' } } } },
        { status: 503 },
      )
    }
    const px2317 = initialQuoteServed ? input.pass1BookPx2317 : input.initialPx2317
    if (url.includes('/orderbook') && symbols.includes('2317')) initialQuoteServed = true
    const data = Object.fromEntries(
      [['2330', 92] as const, ['2317', px2317] as const]
        .filter(([sym]) => symbols.length === 0 || symbols.includes(sym))
        .map(([sym, px]) => [sym, makeQuote(sym, px)]),
    )
    return Response.json({ status: 'ok', quotes: data, orderbooks: data, data })
  }) as typeof fetch
  try {
    await runWithDbRouting(
      f.env,
      'intraday_no_depth_test',
      () => pollIntradayStopLoss(f.env),
      {
        clientFactory: () => ({
          async connect() {},
          async end() {},
          async query(cfg) {
            const text = typeof cfg === 'string' ? cfg : cfg.text
            const values = typeof cfg === 'string' ? [] : [...(cfg.values ?? [])] as any[]
            const trimmed = text.trim()
            if (/^(BEGIN|COMMIT|ROLLBACK|SET LOCAL|SAVEPOINT|RELEASE SAVEPOINT)/i.test(trimmed)) {
              return { rows: [], rowCount: 0, command: trimmed.split(/\s+/)[0].toUpperCase() }
            }
            if (/FOR UPDATE/i.test(trimmed)) {
              forUpdateCalls += 1
              if (forUpdateCalls === 1) {
                nowMs += 6_000
                throw Object.assign(new Error('lock_not_available'), { code: '55P03' })
              }
              return { rows: [{ plan_id: 'p' }], rowCount: 1, command: 'SELECT' }
            }
            if (/^\s*(SELECT|PRAGMA|WITH)\b/i.test(trimmed)) {
              const rows = f.sqls.paper.prepare(trimmed).all(...values) as Record<string, unknown>[]
              return { rows, rowCount: rows.length, command: 'SELECT' }
            }
            const res = f.sqls.paper.prepare(trimmed).run(...values)
            return { rows: [], rowCount: Number(res.changes ?? 0), command: 'EXECUTE' }
          },
        }),
      },
    )
    const all = (sql: string) => f.sqls.paper.prepare(sql).all() as any[]
    return {
      forUpdateCalls,
      retryOrderbook2317Fetches,
      alerts,
      orders: all('SELECT symbol, shares, price, total_cost FROM paper_orders ORDER BY id'),
      settlements: all('SELECT symbol, amount FROM paper_settlements ORDER BY id'),
      errors: all("SELECT symbol, status, detail_json FROM paper_execution_events WHERE status='error' ORDER BY id"),
      left: all('SELECT symbol FROM paper_positions WHERE shares>0').map((r) => r.symbol),
    }
  } finally {
    Date.now = realNow
    globalThis.fetch = realFetch
    console.error = origConsoleError
    registerPgSqlRegistry(null)
  }
}

test('intraday stop-loss: proxy 503 no_depth on retry at limit-down aborts sell, keeps holding, logs error and alerts; other holdings still sell (SA r3 §6)', async () => {
  const r = await runIntradayRetryScenario({ initialPx2317: 45.05, pass1BookPx2317: 45, refreshStatus: 'no_depth' })
  assert.ok(r.forUpdateCalls >= 2, 'must hit simulated 55P03 lock timeout and retry')
  assert.ok(r.retryOrderbook2317Fetches >= 1, 'retry must re-fetch orderbook')
  assert.deepEqual(r.left, ['2317'], 'locked limit-down holding must stay in paper_positions')
  assert.deepEqual(r.orders.map((o) => o.symbol), ['2330'], 'no order for locked 2317; 2330 still sells')
  assert.deepEqual(r.settlements.map((o) => o.symbol), ['2330'])
  assert.equal(r.errors.length, 1)
  assert.equal(r.errors[0].symbol, '2317')
  assert.match(String(r.errors[0].detail_json), /tw_equity_limit_down_unfilled/)
  assert.equal(r.alerts.length, 1)
  assert.match(r.alerts[0], /tw_equity_limit_down_unfilled/)
})

test('intraday stop-loss: proxy 503 no_depth when NOT at limit-down, or other 5xx at limit-down, falls back and still sells (SA r3 §6)', async () => {
  for (const cfg of [
    { initialPx2317: 46, pass1BookPx2317: 46, refreshStatus: 'no_depth' as const },
    { initialPx2317: 45.05, pass1BookPx2317: 45, refreshStatus: 'stale_depth' as const },
    { initialPx2317: 45.05, pass1BookPx2317: 45, refreshStatus: 'http_503' as const },
  ]) {
    const r = await runIntradayRetryScenario(cfg)
    assert.ok(r.retryOrderbook2317Fetches >= 1, `case ${JSON.stringify(cfg)}: retry must re-fetch orderbook`)
    assert.deepEqual(r.left, [], `case ${JSON.stringify(cfg)}: must still sell on fallback`)
    assert.deepEqual(r.orders.map((o) => o.symbol).sort(), ['2317', '2330'])
    assert.deepEqual(r.errors, [])
    assert.deepEqual(r.alerts, [])
  }
})

test('isConfirmedLimitDownNoBid distinguishes confirmed limit-down no-bid from fillable or broken quotes (SA §6)', () => {
  assert.equal(isConfirmedLimitDownNoBid({ last: 45, referencePrice: 50, bid: undefined, ask: 45, bidVolume: 0, bidPrices: [], bidVolumes: [], askPrices: [45] }), true)
  assert.equal(isConfirmedLimitDownNoBid({ last: 45, bid: 0, ask: 45, bidVolume: 0, bidPrices: [0], bidVolumes: [0] }, 50), true)
  assert.equal(isConfirmedLimitDownNoBid({ last: 45, referencePrice: 50, bid: undefined, ask: undefined }, 50), false, 'degraded snapshot without book must not be treated as confirmed no-bid')
  assert.equal(isConfirmedLimitDownNoBid({ last: 45, referencePrice: 50, bid: 45, ask: 45.05, bidVolume: 10, bidPrices: [45], bidVolumes: [10] }), false)
  assert.equal(isConfirmedLimitDownNoBid({ last: 46, referencePrice: 50, bid: undefined, ask: 46.1, bidVolume: 0, bidPrices: [], bidVolumes: [] }), false)
  assert.equal(isConfirmedLimitDownNoBid({ last: 0, referencePrice: 50, bid: undefined, ask: 45, bidVolume: 0 }), false)
  assert.equal(isConfirmedLimitDownNoBid({ last: Number.NaN, referencePrice: 50, bid: undefined, ask: 45 }), false)
  assert.equal(isConfirmedLimitDownNoBid(null, 50), false)
})

test('a refreshed book that covers only part of the shares is not used for the whole order', () => {
  const fill = (filledShares: number, complete: boolean) => ({ fillable: true, filledShares, complete, price: 90, limitPrice: 89.9, legLimitPrices: {}, reason: 'x', detail: {} })
  assert.equal(completeExitRefillOrNull(fill(1000, false), 3000), null)
  assert.equal(completeExitRefillOrNull(fill(3000, true), 3500), null, 'board leg filled, odd-lot leg missing')
  assert.equal(completeExitRefillOrNull({ ...fill(0, false), fillable: false }, 3000), null)
  assert.deepEqual(completeExitRefillOrNull(fill(3000, true), 3000), { price: 90, limitPrice: 89.9 })
})

test('retry leg rule: a confirmed no-bid leg makes the whole order unfillable; a leg the order does not use never matters', () => {
  const now = at('10:50:00')
  const iso = new Date(now).toISOString()
  const book = (lotType: 'board_lot' | 'odd_lot', locked: boolean): IntradayOHLC => ({
    last: 45, bid: locked ? undefined : 45, ask: 45.05, bidPrices: locked ? [] : [45], bidVolumes: locked ? [] : [9_000], askPrices: [45.05], askVolumes: [9_000],
    volumeUnit: lotType === 'odd_lot' ? 'shares' : 'lots', lotType, source: 'shioaji', quoteTime: iso, confirmationTime: iso,
    confirmationMode: 'symbol_event', quoteAgeMs: 0, sourceAgeMs: 0, sessionEpoch: 1,
  })
  for (const boardLocked of [false, true]) for (const oddLocked of [false, true]) for (const shares of [3000, 331, 3331]) {
    const books = { boardLot: book('board_lot', boardLocked), oddLot: book('odd_lot', oddLocked) }
    const fill = completeExitRefillOrNull(resolvePositionExitSellFill(shares, books, {
      slippageTicks: 1, limitDown: 45, sourceMaxAgeMs: { boardLot: 3_000, oddLot: 10_000 }, nowMs: now }), shares)
    const usedLegLocked = (shares >= 1000 && isConfirmedLimitDownNoBid(books.boardLot, 50))
      || (shares % 1000 !== 0 && isConfirmedLimitDownNoBid(books.oddLot, 50))
    assert.equal(fill === null, usedLegLocked, `${shares} board=${boardLocked} odd=${oddLocked}`)
  }
})

// ─── Live PG16: retry inside one executePaperSellBatch (intraday stop-loss path) ─────────────

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const REQUIRE_LIVE_PG = process.env.CI === 'true' || process.env.REQUIRE_LIVE_PG_TESTS === '1'
const SKIP_LIVE_PG = !SERVER_PG_URL && !REQUIRE_LIVE_PG
const TEST_DB = `sv_test_w3_twopass_${process.pid}`
const LIVE_PG_URL = SERVER_PG_URL ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString() : ''

async function pgClient(url: string) {
  const pgMod = await import('pg')
  const Client = (pgMod as any).Client ?? (pgMod as any).default?.Client
  const client = new Client({ connectionString: url })
  await client.connect()
  return client
}
async function onServer(sql: string) {
  if (!SERVER_PG_URL) return
  const c = await pgClient(SERVER_PG_URL)
  try { await c.query(sql) } finally { await c.end() }
}
before(async () => {
  if (REQUIRE_LIVE_PG && !SERVER_PG_URL) throw new Error('PG16_TEST_URL is required when CI=true (SPEC §4.1 #6)')
  await onServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await onServer(`CREATE DATABASE ${TEST_DB}`)
})
after(async () => { await onServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`) })

const DEL = 'DELETE FROM paper_positions WHERE account_id=? AND symbol=?'
const INS = `INSERT INTO paper_orders (account_id, symbol, side, price, total_cost) VALUES (?, ?, 'sell', ?, ?)`
const HEAD = [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL]
const registry = () => createStaticPgSqlRegistry([
  { domain: 'paper', direction: 'read', d1Sql: 'SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?',
    pgSql: 'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2' },
  { domain: 'paper', direction: 'write', d1Sql: DEL, pgSql: 'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2', locks: HEAD },
  { domain: 'paper', direction: 'write', d1Sql: INS, returnsId: true, locks: HEAD,
    pgSql: "INSERT INTO paper.paper_orders (account_id, symbol, side, price, total_cost) VALUES ($1, $2, 'sell', $3, $4) RETURNING id" },
  { domain: 'paper', direction: 'write', locks: HEAD, d1Sql: `INSERT INTO paper_settlements
    (account_id,order_id,symbol,side,amount,trade_date,settlement_date)
    VALUES (?,(SELECT id FROM paper_orders WHERE id=last_insert_rowid()
      AND account_id=? AND symbol=? AND side='sell' AND total_cost=?),?,'sell',?,?,?)`,
    pgSql: `INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
      VALUES ($1, (SELECT id FROM paper.paper_orders WHERE id = currval(pg_get_serial_sequence('paper.paper_orders', 'id'))
        AND account_id = $2 AND symbol = $3 AND side = 'sell' AND total_cost = $4), $5, 'sell', $6, $7, $8)` },
  { domain: 'paper', direction: 'read', d1Sql: `SELECT order_id FROM paper_settlements
    WHERE account_id=? AND symbol=? AND side='sell' ORDER BY id DESC LIMIT 1`,
    pgSql: "SELECT order_id FROM paper.paper_settlements WHERE account_id = $1 AND symbol = $2 AND side = 'sell' ORDER BY id DESC LIMIT 1" },
])

async function liveSell(input: {
  blocker?: { sql: string; releaseAfterMs: number }
  refresh: (call: number, sell: (price: number) => { statements: D1PreparedStatement[]; proceeds: number }) => Promise<{ statements: D1PreparedStatement[]; proceeds: number } | null>
}) {
  const admin = await pgClient(LIVE_PG_URL)
  const blocker = await pgClient(LIVE_PG_URL)
  registerPgSqlRegistry(registry())
  const realNow = Date.now
  const offset = Date.parse('2026-12-28T13:10:00+08:00') - realNow()
  try {
    await admin.query(`DROP SCHEMA IF EXISTS paper CASCADE; CREATE SCHEMA paper;
      CREATE TABLE paper.l4_portfolio_head_v1 (account_id BIGINT PRIMARY KEY, plan_id TEXT);
      CREATE TABLE paper.paper_positions (account_id BIGINT, symbol TEXT, shares BIGINT, PRIMARY KEY (account_id, symbol));
      CREATE TABLE paper.paper_orders (id BIGSERIAL PRIMARY KEY, account_id BIGINT, symbol TEXT, side TEXT, price DOUBLE PRECISION, total_cost DOUBLE PRECISION);
      CREATE TABLE paper.paper_settlements (id BIGSERIAL PRIMARY KEY, account_id BIGINT, order_id BIGINT NOT NULL, symbol TEXT, side TEXT, amount DOUBLE PRECISION, trade_date TEXT, settlement_date TEXT);
      INSERT INTO paper.l4_portfolio_head_v1 VALUES (1, 'p'); INSERT INTO paper.paper_positions VALUES (1, '2330', 1000)`)
    const kv = createMemoryKV()
    for (const domain of DATA_DOMAINS) await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
    const stub = { prepare() { throw new Error('d1_used_in_pg_mode') } } as unknown as D1Database
    const env = { DB: stub, CORE_DB: stub, MARKET_DB: stub, LEARNING_DB: stub, OPS_DB: stub, EXECUTION_DB: stub, PAPER_DB: stub, RESEARCH_DB: stub,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','), MULTI_D1_STRICT: 'true', KV: kv, HYPERDRIVE: { connectionString: LIVE_PG_URL } } as unknown as Bindings
    let released: Promise<unknown> = Promise.resolve()
    if (input.blocker) {
      await blocker.query('BEGIN')
      await blocker.query(input.blocker.sql)
      released = new Promise((resolve) => setTimeout(() => resolve(blocker.query('COMMIT')), input.blocker!.releaseAfterMs))
    }
    const events: PaperSellQuoteRefreshEvent[] = []
    const applied: number[] = []
    let calls = 0
    const startedAt = realNow()
    Date.now = () => realNow() + offset
    await runWithDbRouting(env, 'twopass_live', async () => {
      const db = databaseForDataDomain(env, 'paper')
      const sell = (price: number) => ({ statements: [db.prepare(DEL).bind(1, '2330'), db.prepare(INS).bind(1, '2330', price, price * 1000)],
        proceeds: price * 1000, apply: () => { applied.push(price) } })
      const first = sell(100)
      await executePaperSellBatch(env, first.statements, '2330', first.proceeds, undefined, {
        expectedShares: 1000, lockTimeoutMs: 300, retryDelayMs: 10,
        quoteFetchedAtMs: Date.now() - 6_000,
        refreshSellOnRetry: () => input.refresh(++calls, sell),
        onQuoteRefresh: (e) => { events.push(e) },
      })
    })
    const elapsedMs = realNow() - startedAt
    await released
    const orders = (await admin.query('SELECT price FROM paper.paper_orders')).rows.map((r: any) => Number(r.price))
    const amounts = (await admin.query('SELECT amount FROM paper.paper_settlements')).rows.map((r: any) => Number(r.amount))
    return { events, applied, calls, orders, amounts, elapsedMs }
  } finally {
    Date.now = realNow
    registerPgSqlRegistry(null)
    await blocker.end()
    await admin.end()
  }
}

test('LIVE PG16: a retry after a real lock timeout refreshes the quote without isRetryPass (intraday stop-loss path)', { skip: SKIP_LIVE_PG }, async () => {
  const r = await liveSell({
    blocker: { sql: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL.replace('$1', '1'), releaseAfterMs: 450 },
    refresh: async (_n, sell) => sell(98),
  })
  assert.equal(r.calls, 1, 'the first attempt never got the lock, so the second one must refresh')
  assert.deepEqual(r.orders, [98])
  assert.deepEqual(r.amounts, [98_000])
})

test('LIVE PG16: a hung quote refresh cannot hold the account lock; the original quote sells', { skip: SKIP_LIVE_PG, timeout: 20_000 }, async () => {
  const r = await liveSell({
    blocker: { sql: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL.replace('$1', '1'), releaseAfterMs: 450 },
    refresh: async (_n, sell) => { await new Promise((resolve) => setTimeout(resolve, 6_000)); return sell(98) },
  })
  assert.deepEqual(r.orders, [100])
  assert.deepEqual(r.applied, [], 'a late quote must not change what the caller reports')
  assert.match(String(r.events[0]?.fallbackReason), /sell_quote_refresh_timeout/)
  assert.ok(r.elapsedMs < 4_000, `held for ${r.elapsedMs}ms`)
})

test('LIVE PG16: confirmed limit-down no-bid abort rolls back and leaves position intact without retrying (SA §6)', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await pgClient(LIVE_PG_URL)
  const blocker = await pgClient(LIVE_PG_URL)
  registerPgSqlRegistry(registry())
  const realNow = Date.now
  const offset = Date.parse('2026-12-28T13:10:00+08:00') - realNow()
  try {
    await admin.query(`DROP SCHEMA IF EXISTS paper CASCADE; CREATE SCHEMA paper;
      CREATE TABLE paper.l4_portfolio_head_v1 (account_id BIGINT PRIMARY KEY, plan_id TEXT);
      CREATE TABLE paper.paper_positions (account_id BIGINT, symbol TEXT, shares BIGINT, PRIMARY KEY (account_id, symbol));
      CREATE TABLE paper.paper_orders (id BIGSERIAL PRIMARY KEY, account_id BIGINT, symbol TEXT, side TEXT, price DOUBLE PRECISION, total_cost DOUBLE PRECISION);
      CREATE TABLE paper.paper_settlements (id BIGSERIAL PRIMARY KEY, account_id BIGINT, order_id BIGINT NOT NULL, symbol TEXT, side TEXT, amount DOUBLE PRECISION, trade_date TEXT, settlement_date TEXT);
      INSERT INTO paper.l4_portfolio_head_v1 VALUES (1, 'p'); INSERT INTO paper.paper_positions VALUES (1, '2330', 1000)`)
    const kv = createMemoryKV()
    for (const domain of DATA_DOMAINS) await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
    const stub = { prepare() { throw new Error('d1_used_in_pg_mode') } } as unknown as D1Database
    const env = { DB: stub, CORE_DB: stub, MARKET_DB: stub, LEARNING_DB: stub, OPS_DB: stub, EXECUTION_DB: stub, PAPER_DB: stub, RESEARCH_DB: stub,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','), MULTI_D1_STRICT: 'true', KV: kv, HYPERDRIVE: { connectionString: LIVE_PG_URL } } as unknown as Bindings
    await blocker.query('BEGIN')
    await blocker.query(PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL.replace('$1', '1'))
    const released = new Promise((resolve) => setTimeout(() => resolve(blocker.query('COMMIT')), 450))
    const events: PaperSellQuoteRefreshEvent[] = []
    let calls = 0
    Date.now = () => realNow() + offset
    await assert.rejects(
      () => runWithDbRouting(env, 'twopass_live_ld', async () => {
        const db = databaseForDataDomain(env, 'paper')
        await executePaperSellBatch(
          env,
          [db.prepare(DEL).bind(1, '2330'), db.prepare(INS).bind(1, '2330', 100, 100_000)],
          '2330',
          100_000,
          undefined,
          {
            expectedShares: 1000, lockTimeoutMs: 300, retryDelayMs: 10,
            quoteFetchedAtMs: Date.now() - 6_000,
            refreshSellOnRetry: async () => { calls += 1; throw new PaperSellAbortError(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR) },
            onQuoteRefresh: (e) => { events.push(e) },
          },
        )
      }),
      /tw_equity_limit_down_unfilled/,
    )
    await released
    assert.equal(calls, 1)
    assert.equal(events[0]?.fallbackReason, PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR)
    assert.equal((await admin.query('SELECT COUNT(*)::int AS c FROM paper.paper_orders')).rows[0].c, 0)
    assert.equal((await admin.query('SELECT COUNT(*)::int AS c FROM paper.paper_settlements')).rows[0].c, 0)
    assert.equal(Number((await admin.query("SELECT shares FROM paper.paper_positions WHERE symbol='2330'")).rows[0].shares), 1000)
  } finally {
    Date.now = realNow
    registerPgSqlRegistry(null)
    await blocker.end()
    await admin.end()
  }
})

test('LIVE PG16: refreshed once then rolled back again: the order and the reported price stay the same quote', { skip: SKIP_LIVE_PG }, async () => {
  const r = await liveSell({
    // The row lock is not the account lock: attempt 1..2 get the account lock and fail inside the batch.
    blocker: { sql: "SELECT 1 FROM paper.paper_positions WHERE account_id=1 AND symbol='2330' FOR UPDATE", releaseAfterMs: 800 },
    refresh: async (n, sell) => { if (n > 1) throw new Error('broker_down'); return sell(98) },
  })
  assert.deepEqual(r.orders, [98])
  assert.equal(r.applied.at(-1), r.orders[0])
  assert.equal(r.calls, 1, 'the refreshed quote is still fresh, so it is not fetched again')
})
